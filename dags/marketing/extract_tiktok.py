import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
import requests
from dotenv import load_dotenv

for env_path in (".env", "/opt/airflow/.env"):
    if os.path.exists(env_path):
        load_dotenv(env_path)

log = logging.getLogger("tiktok_etl")

TIKTOK_BASE = os.environ.get("TIKTOK_BASE", "https://business-api.tiktok.com/open_api/v1.3").rstrip("/")
TT_DIMENSIONS = ["ad_id", "stat_time_day", "country_code"]
TT_METRICS = [
    "campaign_id", "campaign_name", "adgroup_id", "adgroup_name", "ad_name",
    "spend", "impressions", "clicks", "conversion", "purchase", "total_purchase_value",
]
RETRY_CODES = {40100, 50000, 50001, 50002}   # rate limit + lỗi hệ thống tạm thời

session = requests.Session()


def _tiktok_token() -> str:
    token = os.environ.get("TIKTOK_ACCESS_TOKEN") or os.environ.get("TIKTOK_TOKEN")
    if not token:
        raise ValueError("Thiếu biến môi trường TIKTOK_ACCESS_TOKEN (hoặc TIKTOK_TOKEN) trong .env")
    return token


def tiktok_get(path, params=None, max_retry=6):
    """GET có retry + backoff. Trả về body['data']. Hết số lần thử thì raise."""
    headers = {"Access-Token": _tiktok_token()}
    for attempt in range(max_retry):
        wait = min(300, 20 * 2 ** attempt)
        try:
            body = session.get(TIKTOK_BASE + path, headers=headers, params=params, timeout=60).json()
        except (requests.RequestException, ValueError) as e:
            log.warning("Lỗi mạng/JSON (%s), chờ %ss", e, wait)
            time.sleep(wait)
            continue
        code = body.get("code")
        if code == 0:
            return body["data"]
        if code in RETRY_CODES:
            log.warning("TikTok code %s, chờ %ss", code, wait)
            time.sleep(wait)
            continue
        raise RuntimeError(f"TikTok báo lỗi code={code}: {body.get('message')}")
    raise RuntimeError(f"Hết {max_retry} lần thử: {path}")


def lay_advertisers():
    """Lấy danh sách advertiser; truyền app_id + secret nếu có trong môi trường."""
    params = {}
    if os.environ.get("TIKTOK_APP_ID") and os.environ.get("TIKTOK_APP_SECRET"):
        params = {
            "app_id": os.environ["TIKTOK_APP_ID"],
            "secret": os.environ["TIKTOK_APP_SECRET"],
        }
    data = tiktok_get("/oauth2/advertiser/get/", params=params or None)
    return data["list"]


def lay_currency(advertiser_ids):
    """Trả về {advertiser_id: {'currency':..., 'timezone':...}}, gọi theo lô 100."""
    info = {}
    for i in range(0, len(advertiser_ids), 100):
        data = tiktok_get("/advertiser/info/", {
            "advertiser_ids": json.dumps(advertiser_ids[i:i + 100]),
            "fields": json.dumps(["advertiser_id", "currency", "timezone"]),
        })
        for a in data["list"]:
            info[a["advertiser_id"]] = a
    return info


def num(x, kieu=float):
    """Ép kiểu an toàn: None / '' / '-' -> 0."""
    try:
        return kieu(float(x))
    except (TypeError, ValueError):
        return kieu(0)


def date_chunks(start, end, days=7):
    cur = start
    while cur <= end:
        yield cur, min(cur + timedelta(days=days - 1), end)
        cur += timedelta(days=days)


def lay_tiktok_advertiser(adv, currency, start, end):
    rows = []
    for s, e in date_chunks(start, end):
        page = 1
        while True:
            data = tiktok_get("/report/integrated/get/", {
                "advertiser_id": adv["advertiser_id"],
                "report_type": "BASIC", "data_level": "AUCTION_AD",
                "dimensions": json.dumps(TT_DIMENSIONS),
                "metrics": json.dumps(TT_METRICS),
                "start_date": str(s), "end_date": str(e),
                "page": page, "page_size": 1000,
            })
            for it in data["list"]:
                d, m = it["dimensions"], it["metrics"]
                rows.append({
                    "report_date": d["stat_time_day"][:10],
                    "platform": "tiktok",
                    "account_id": adv["advertiser_id"],
                    "account_name": adv.get("advertiser_name"),
                    "account_currency": currency,
                    "campaign_id": m.get("campaign_id"), "campaign_name": m.get("campaign_name"),
                    "adset_id": m.get("adgroup_id"),     "adset_name": m.get("adgroup_name"),
                    "ad_id": d.get("ad_id"),             "ad_name": m.get("ad_name"),
                    "country_code": d.get("country_code"),
                    "spend": num(m.get("spend")),
                    "impressions": num(m.get("impressions"), int),
                    "clicks": num(m.get("clicks"), int),
                    "installs": num(m.get("conversion"), int),
                    "purchases": num(m.get("purchase"), int),
                    "purchase_value": num(m.get("total_purchase_value")),
                })
            if page >= data["page_info"]["total_page"]:
                break
            page += 1
    return rows


def lay_tiktok(start, end, advertisers):
    info = lay_currency([a["advertiser_id"] for a in advertisers])
    frames, failed = [], []
    for adv in advertisers:
        try:
            cur = info.get(adv["advertiser_id"], {}).get("currency")
            rows = lay_tiktok_advertiser(adv, cur, start, end)
            if rows:
                frames.append(pd.DataFrame(rows))
            log.info("TikTok %-36s xong, %d dòng", adv.get("advertiser_name"), len(rows))
        except Exception as e:                    # 1 advertiser lỗi không làm hỏng cả job
            log.error("TikTok %s lỗi: %s", adv.get("advertiser_name"), e)
            failed.append(adv["advertiser_id"])
    df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    df["ingested_at"] = datetime.now(timezone.utc)
    return df, failed
