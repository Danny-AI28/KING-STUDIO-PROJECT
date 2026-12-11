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
        load_dotenv(env_path, override=True)

log = logging.getLogger("tiktok_etl")

TIKTOK_BASE = os.environ.get("TIKTOK_BASE", "https://business-api.tiktok.com/open_api/v1.3").rstrip("/")
TT_DIMENSIONS = ["ad_id", "stat_time_day", "country_code"]
TT_METRICS = [
    "campaign_id", "campaign_name", "adgroup_id", "adgroup_name", "ad_name",
    "spend", "impressions", "clicks", "conversion", "purchase", "total_purchase_value",
]
RETRY_HTTP = {429, 500, 502, 503, 504}
RETRY_CODES = {40100, 50000, 50001, 50002}  # Rate limit & lỗi tạm thời phía TikTok
TIKTOK_COLUMNS = [
    "report_date", "platform", "account_id", "account_name", "account_currency",
    "campaign_id", "campaign_name", "adset_id", "adset_name", "ad_id", "ad_name",
    "country_code", "spend", "impressions", "clicks", "installs", "purchases",
    "purchase_value",
]

session = requests.Session()


def _tiktok_token() -> str:
    token = os.environ.get("TIKTOK_ACCESS_TOKEN") or os.environ.get("TIKTOK_TOKEN")
    if not token:
        raise ValueError("Thiếu biến môi trường TIKTOK_ACCESS_TOKEN (hoặc TIKTOK_TOKEN) trong .env")
    return token


def tiktok_get(path: str, params: dict | None = None, max_retry: int = 3) -> dict:
    """GET tới TikTok API, tự retry khi gặp lỗi mạng, HTTP 429/5xx hoặc TikTok rate limit code."""
    headers = {"Access-Token": _tiktok_token()}
    for attempt in range(max_retry):
        wait = min(60, 10 * 2 ** attempt)
        try:
            resp = session.get(TIKTOK_BASE + path, headers=headers, params=params, timeout=60)
            body = resp.json()
        except requests.RequestException as e:
            log.warning("TikTok lỗi mạng (%s), thử lại sau %ss (%d/%d)", e, wait, attempt + 1, max_retry)
            time.sleep(wait)
            continue
        except ValueError:
            if resp.status_code in RETRY_HTTP:
                log.warning("TikTok HTTP %s (non-JSON), chờ %ss", resp.status_code, wait)
                time.sleep(wait)
                continue
            raise RuntimeError(f"TikTok trả về non-JSON HTTP {resp.status_code}: {resp.text[:300]}")

        code = body.get("code")
        if code == 0:
            return body.get("data", {})
        if code in RETRY_CODES or resp.status_code in RETRY_HTTP:
            log.warning("TikTok rate limit/tạm thời (code=%s, http=%s), chờ %ss", code, resp.status_code, wait)
            time.sleep(wait)
            continue
        raise RuntimeError(f"TikTok báo lỗi code={code}: {body.get('message')}")

    raise RuntimeError(f"Hết {max_retry} lần thử gọi TikTok: {path}")


def lay_advertisers() -> list[dict]:
    """Lấy danh sách advertiser đang quản lý."""
    params = {}
    if os.environ.get("TIKTOK_APP_ID") and os.environ.get("TIKTOK_APP_SECRET"):
        params = {
            "app_id": os.environ["TIKTOK_APP_ID"],
            "secret": os.environ["TIKTOK_APP_SECRET"],
        }
    data = tiktok_get("/oauth2/advertiser/get/", params=params or None)
    return data.get("list", [])


def lay_currency(advertiser_ids: list[str]) -> dict[str, dict]:
    """Lấy currency & timezone của các advertiser theo lô tối đa 100 ID/request."""
    info: dict[str, dict] = {}
    for i in range(0, len(advertiser_ids), 100):
        data = tiktok_get("/advertiser/info/", {
            "advertiser_ids": json.dumps(advertiser_ids[i:i + 100]),
            "fields": json.dumps(["advertiser_id", "currency", "timezone"]),
        })
        for a in data.get("list", []):
            info[a["advertiser_id"]] = a
    return info


def num(x, kieu=float):
    """Ép kiểu an toàn cho số liệu TikTok (None / '' / '-' -> 0)."""
    try:
        return kieu(float(x))
    except (TypeError, ValueError):
        return kieu(0)


def date_chunks(start, end, days: int = 7):
    """Chia khoảng [start, end] thành từng đoạn tối đa `days` ngày."""
    cur = start
    while cur <= end:
        yield cur, min(cur + timedelta(days=days - 1), end)
        cur += timedelta(days=days)


def lay_tiktok_advertiser(adv: dict, currency: str | None, start, end) -> list[dict]:
    """Kéo toàn bộ report cấp Ad theo ngày & quốc gia cho 1 advertiser."""
    rows: list[dict] = []
    for s, e in date_chunks(start, end):
        page = 1
        while True:
            data = tiktok_get("/report/integrated/get/", {
                "advertiser_id": adv["advertiser_id"],
                "report_type": "BASIC",
                "data_level": "AUCTION_AD",
                "dimensions": json.dumps(TT_DIMENSIONS),
                "metrics": json.dumps(TT_METRICS),
                "start_date": str(s),
                "end_date": str(e),
                "page": page,
                "page_size": 1000,
            })
            for it in data.get("list", []):
                d = it.get("dimensions", {})
                m = it.get("metrics", {})
                rows.append({
                    "report_date": d["stat_time_day"][:10],
                    "platform": "tiktok",
                    "account_id": adv["advertiser_id"],
                    "account_name": adv.get("advertiser_name"),
                    "account_currency": currency,
                    "campaign_id": m.get("campaign_id"),
                    "campaign_name": m.get("campaign_name"),
                    "adset_id": m.get("adgroup_id"),      # TikTok gọi là adgroup, chuẩn hóa sang adset
                    "adset_name": m.get("adgroup_name"),
                    "ad_id": d.get("ad_id"),
                    "ad_name": m.get("ad_name"),
                    "country_code": d.get("country_code"),
                    "spend": num(m.get("spend")),
                    "impressions": num(m.get("impressions"), int),
                    "clicks": num(m.get("clicks"), int),
                    "installs": num(m.get("conversion"), int),
                    "purchases": num(m.get("purchase"), int),
                    "purchase_value": num(m.get("total_purchase_value")),
                })
            total_page = data.get("page_info", {}).get("total_page", 1)
            if page >= total_page:
                break
            page += 1
    return rows


def lay_tiktok(start, end, advertisers: list[dict]) -> tuple[pd.DataFrame, list[str]]:
    """Điểm vào chính: trích xuất toàn bộ advertisers TikTok -> (df, danh_sách_id_lỗi)."""
    info = lay_currency([a["advertiser_id"] for a in advertisers]) if advertisers else {}
    all_rows: list[dict] = []
    failed: list[str] = []

    for adv in advertisers:
        try:
            cur = info.get(adv["advertiser_id"], {}).get("currency")
            rows = lay_tiktok_advertiser(adv, cur, start, end)
            all_rows.extend(rows)
            log.info("TikTok %-36s xong, %d dòng", adv.get("advertiser_name"), len(rows))
        except Exception as e:
            log.error("TikTok %s lỗi: %s", adv.get("advertiser_name"), e)
            failed.append(str(adv["advertiser_id"]))

    df = pd.DataFrame(all_rows, columns=TIKTOK_COLUMNS)
    df["ingested_at"] = datetime.now(timezone.utc)
    return df, failed