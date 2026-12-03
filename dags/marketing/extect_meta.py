import json
import logging
import os
import time
from datetime import datetime, timezone

import pandas as pd
import requests
from dotenv import load_dotenv

for env_path in (".env", "/opt/airflow/.env"):
    if os.path.exists(env_path):
        load_dotenv(env_path)

log = logging.getLogger("meta_etl")

META_BASE = os.environ.get("META_BASE", "https://graph.huydata.com/v21.0").rstrip("/")
FIELDS = (
    "campaign_id,campaign_name,adset_id,adset_name,"
    "ad_id,ad_name,spend,impressions,clicks,actions,action_values"
)
RETRY_HTTP = {429, 500, 502, 503, 504}
RETRY_META_CODES = {4, 17, 32, 613}

session = requests.Session()


def _meta_token() -> str:
    token = os.environ.get("META_ACCESS_TOKEN") or os.environ.get("META_TOKEN")
    if not token:
        raise ValueError("Thiếu biến môi trường META_ACCESS_TOKEN (hoặc META_TOKEN) trong .env")
    return token


def meta_get(url: str, params: dict | None = None, max_retry: int = 6) -> dict:
    """Gửi GET tới Meta API, tự retry khi gặp rate limit (code 17) hoặc lỗi mạng/5xx."""
    for attempt in range(max_retry):
        wait = min(300, 20 * 2 ** attempt)
        try:
            resp = session.get(url, params=params, timeout=60)
        except requests.RequestException as e:
            log.warning("Meta lỗi mạng (%s), chờ %ss", e, wait)
            time.sleep(wait)
            continue

        try:
            body = resp.json()
        except ValueError:
            if resp.status_code in RETRY_HTTP:
                log.warning("Meta HTTP %s, chờ %ss", resp.status_code, wait)
                time.sleep(wait)
                continue
            raise RuntimeError(f"Meta trả về non-JSON HTTP {resp.status_code}: {resp.text[:300]}")

        if "error" not in body:
            return body

        err = body["error"]
        err_code = err.get("code")
        if err_code in RETRY_META_CODES or resp.status_code in RETRY_HTTP:
            log.warning("Meta rate limit/tạm thời (code=%s), chờ %ss", err_code, wait)
            time.sleep(wait)
            continue
        raise RuntimeError(f"Meta báo lỗi: {err}")

    raise RuntimeError(f"Hết {max_retry} lần thử gọi Meta: {url}")


def lay_meta_accounts() -> list[dict]:
    """Lấy toàn bộ ad accounts đang quản lý."""
    accounts = []
    url = f"{META_BASE}/me/adaccounts"
    params = {
        "access_token": _meta_token(),
        "fields": "id,account_id,name,currency",
        "limit": 500,
    }
    while url:
        body = meta_get(url, params)
        accounts.extend(body.get("data", []))
        url = body.get("paging", {}).get("next")
        params = None
    return accounts


def lay_action(actions, ten: str) -> float:
    """Tìm trong danh sách actions phần tử có action_type == ten; không có -> 0."""
    for a in actions or []:
        if a.get("action_type") == ten:
            return float(a.get("value", 0))
    return 0.0


def lay_meta(start, end, accounts: list[dict] | None = None) -> pd.DataFrame:
    """Trích xuất dữ liệu quảng cáo Meta Ads theo ngày và quốc gia."""
    if accounts is None:
        accounts = lay_meta_accounts()

    token = _meta_token()
    rows = []
    failed = []

    for acc in accounts:
        acc_rows = 0
        url = f"{META_BASE}/{acc['id']}/insights"
        params = {
            "access_token": token,
            "level": "ad",
            "fields": FIELDS,
            "time_range": json.dumps({"since": str(start), "until": str(end)}),
            "time_increment": 1,
            "breakdowns": "country",
            "limit": 500,
        }
        try:
            while url:
                body = meta_get(url, params)
                for it in body.get("data", []):
                    rows.append({
                        "report_date": it["date_start"],
                        "platform": "meta",
                        "account_id": acc["account_id"],
                        "account_name": acc.get("name"),
                        "account_currency": acc.get("currency", "USD"),
                        "campaign_id": it.get("campaign_id"),
                        "campaign_name": it.get("campaign_name"),
                        "adset_id": it.get("adset_id"),
                        "adset_name": it.get("adset_name"),
                        "ad_id": it.get("ad_id"),
                        "ad_name": it.get("ad_name"),
                        "country_code": it.get("country"),
                        "spend": float(it.get("spend") or 0.0),
                        "impressions": int(it.get("impressions") or 0),
                        "clicks": int(it.get("clicks") or 0),
                        "installs": int(lay_action(it.get("actions"), "mobile_app_install")),
                        "purchases": int(lay_action(it.get("actions"), "app_custom_event.fb_mobile_purchase")),
                        "purchase_value": lay_action(it.get("action_values"), "app_custom_event.fb_mobile_purchase"),
                    })
                    acc_rows += 1
                url = body.get("paging", {}).get("next")
                params = None
            log.info("Meta %-36s xong, %d dòng", acc.get("name"), acc_rows)
        except Exception as e:
            log.error("Meta %s lỗi: %s", acc.get("name"), e)
            failed.append(acc.get("account_id") or acc.get("id"))

    if failed and not rows:
        raise RuntimeError(f"Toàn bộ Meta ad accounts thất bại: {failed}")

    df = pd.DataFrame(rows)
    df["ingested_at"] = datetime.now(timezone.utc)
    return df
