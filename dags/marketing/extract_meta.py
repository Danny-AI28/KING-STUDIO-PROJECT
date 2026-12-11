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
        load_dotenv(env_path, override=True)

log = logging.getLogger("meta_etl")

META_BASE = os.environ.get("META_BASE", "https://graph.huydata.com/v21.0").rstrip("/")
FIELDS = (
    "campaign_id,campaign_name,adset_id,adset_name,"
    "ad_id,ad_name,spend,impressions,clicks,actions,action_values"
)
RETRY_HTTP = {429, 500, 502, 503, 504}
RETRY_META_CODES = {4, 17, 32, 613}
META_COLUMNS = [
    "report_date", "platform", "account_id", "account_name", "account_currency",
    "campaign_id", "campaign_name", "adset_id", "adset_name", "ad_id", "ad_name",
    "country_code", "spend", "impressions", "clicks", "installs", "purchases",
    "purchase_value",
]

session = requests.Session()


def _meta_token() -> str:
    token = os.environ.get("META_ACCESS_TOKEN") or os.environ.get("META_TOKEN")
    if not token:
        raise ValueError("Thiếu biến môi trường META_ACCESS_TOKEN (hoặc META_TOKEN) trong .env")
    return token


def meta_get(url: str, params: dict | None = None, max_retry: int = 3) -> dict:
    """Gửi GET tới Meta API, tự retry khi gặp rate limit hoặc lỗi mạng/5xx."""
    for attempt in range(max_retry):
        wait = min(60, 10 * 2 ** attempt)  # 10s -> 20s -> 40s (tối đa ~70s, không treo worker 15 phút)
        try:
            resp = session.get(url, params=params, timeout=60)
            body = resp.json()
        except requests.RequestException as e:
            log.warning("Meta lỗi mạng (%s), thử lại sau %ss (%d/%d)", e, wait, attempt + 1, max_retry)
            time.sleep(wait)
            continue
        except ValueError:
            if resp.status_code in RETRY_HTTP:
                log.warning("Meta HTTP %s (non-JSON), thử lại sau %ss", resp.status_code, wait)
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
    params = {"access_token": _meta_token(), "fields": "id,account_id,name,currency", "limit": 500}
    while url:
        body = meta_get(url, params)
        accounts.extend(body.get("data", []))
        url = body.get("paging", {}).get("next")
        params = None
    return accounts


def _to_action_map(items: list[dict] | None) -> dict[str, float]:
    """Chuyển mảng actions/action_values thành dict {action_type: value} để tra cứu O(1)."""
    result: dict[str, float] = {}
    for item in items or []:
        action_type = item.get("action_type")
        if action_type:
            result[action_type] = float(item.get("value") or 0.0)
    return result


def lay_meta(
    start,
    end,
    accounts: list[dict] | None = None,
    return_failed: bool = False,
) -> pd.DataFrame | tuple[pd.DataFrame, list[str]]:
    """Trích xuất dữ liệu quảng cáo Meta Ads theo ngày và quốc gia."""
    if accounts is None:
        accounts = lay_meta_accounts()

    token = _meta_token()
    rows: list[dict] = []
    failed: list[str] = []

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
                    actions = _to_action_map(it.get("actions"))
                    action_vals = _to_action_map(it.get("action_values"))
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
                        "installs": int(actions.get("mobile_app_install", 0.0)),
                        "purchases": int(actions.get("app_custom_event.fb_mobile_purchase", 0.0)),
                        "purchase_value": action_vals.get("app_custom_event.fb_mobile_purchase", 0.0),
                    })
                    acc_rows += 1
                url = body.get("paging", {}).get("next")
                params = None
            log.info("Meta %-36s xong, %d dòng", acc.get("name"), acc_rows)
        except Exception as e:
            log.error("Meta %s lỗi: %s", acc.get("name"), e)
            failed.append(str(acc.get("account_id") or acc.get("id")))

    if failed:
        log.warning("Tổng hợp Meta: %d/%d accounts thất bại: %s", len(failed), len(accounts), failed)
        if not rows:
            raise RuntimeError(f"Toàn bộ Meta ad accounts thất bại: {failed}")

    df = pd.DataFrame(rows, columns=META_COLUMNS)
    df["ingested_at"] = datetime.now(timezone.utc)
    return (df, failed) if return_failed else df