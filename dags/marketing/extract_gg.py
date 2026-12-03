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

log = logging.getLogger("google_etl")

GOOGLE_BASE = os.environ.get("GOOGLE_BASE", "https://googleads.huydata.com/v18").rstrip("/")
MCC_ID = os.environ.get("GOOGLE_LOGIN_CUSTOMER_ID", "9990001111")
RETRY_HTTP = {429, 500, 502, 503, 504}

_tok = {"value": None, "exp": 0.0}
session = requests.Session()


def _google_dev_token() -> str:
    dev = os.environ.get("GOOGLE_DEVELOPER_TOKEN") or os.environ.get("GOOGLE_DEV_TOKEN")
    if not dev:
        raise ValueError("Thiếu biến môi trường GOOGLE_DEVELOPER_TOKEN trong .env")
    return dev


def google_token() -> str:
    """Ưu tiên dùng OAuth refresh nếu có đủ client_id/secret/refresh_token; ngược lại dùng GOOGLE_ACCESS_TOKEN."""
    client_id = os.environ.get("GOOGLE_CLIENT_ID")
    client_secret = os.environ.get("GOOGLE_CLIENT_SECRET")
    refresh_token = os.environ.get("GOOGLE_REFRESH_TOKEN")

    if client_id and client_secret and refresh_token:
        if time.time() > _tok["exp"] - 60:
            r = session.post(
                "https://oauth2.googleapis.com/token",
                data={
                    "client_id": client_id,
                    "client_secret": client_secret,
                    "refresh_token": refresh_token,
                    "grant_type": "refresh_token",
                },
                timeout=60,
            )
            r.raise_for_status()
            j = r.json()
            _tok.update(value=j["access_token"], exp=time.time() + j["expires_in"])
        return _tok["value"]

    direct = os.environ.get("GOOGLE_ACCESS_TOKEN") or os.environ.get("GOOGLE_TOKEN")
    if not direct:
        raise ValueError("Thiếu biến môi trường GOOGLE_ACCESS_TOKEN (hoặc GOOGLE_TOKEN) trong .env")
    return direct


def google_headers() -> dict:
    return {
        "Authorization": f"Bearer {google_token()}",
        "developer-token": _google_dev_token(),
        "login-customer-id": MCC_ID,
        "Content-Type": "application/json",
    }


def _google_get(url: str, max_retry: int = 6) -> dict:
    for attempt in range(max_retry):
        wait = min(300, 20 * 2 ** attempt)
        try:
            r = session.get(url, headers=google_headers(), timeout=60)
        except requests.RequestException as e:
            log.warning("Lỗi mạng Google (%s), chờ %ss", e, wait)
            time.sleep(wait)
            continue
        if r.status_code == 200:
            return r.json()
        if r.status_code == 401:
            _tok["exp"] = 0
            continue
        if r.status_code in RETRY_HTTP:
            log.warning("Google HTTP %s, chờ %ss", r.status_code, wait)
            time.sleep(wait)
            continue
        raise RuntimeError(f"Google báo lỗi HTTP {r.status_code}: {r.text[:300]}")
    raise RuntimeError(f"Hết {max_retry} lần thử: {url}")


def google_query(customer_id: str, gaql: str, max_retry: int = 6) -> list[dict]:
    """POST GAQL tới searchStream, có retry + backoff. Trả về danh sách dòng."""
    url = f"{GOOGLE_BASE}/customers/{customer_id}/googleAds:searchStream"
    for attempt in range(max_retry):
        wait = min(300, 20 * 2 ** attempt)
        try:
            r = session.post(url, headers=google_headers(), json={"query": gaql}, timeout=120)
        except requests.RequestException as e:
            log.warning("Lỗi mạng (%s), chờ %ss", e, wait)
            time.sleep(wait)
            continue
        if r.status_code == 200:
            return [row for goi in r.json() for row in goi.get("results", [])]
        if r.status_code == 401:
            _tok["exp"] = 0
            continue
        if r.status_code in RETRY_HTTP:
            try:
                wait = float(r.headers.get("Retry-After") or wait)
            except ValueError:
                pass
            log.warning("Google HTTP %s, chờ %ss", r.status_code, wait)
            time.sleep(wait)
            continue
        raise RuntimeError(f"Google báo lỗi HTTP {r.status_code}: {r.text[:300]}")
    raise RuntimeError(f"Hết {max_retry} lần thử: customer {customer_id}")


def lay_accounts() -> list[dict]:
    """Lấy danh sách tài khoản quảng cáo qua listAccessibleCustomers (fallback sang customer_client)."""
    accounts = []
    try:
        res = _google_get(f"{GOOGLE_BASE}/customers:listAccessibleCustomers")
        for rn in res.get("resourceNames", []):
            cid = rn.split("/")[-1]
            rows = google_query(
                cid,
                "SELECT customer.id, customer.descriptive_name, customer.currency_code FROM customer",
            )
            for r in rows:
                c = r["customer"]
                accounts.append({
                    "id": str(c["id"]),
                    "name": c.get("descriptiveName"),
                    "currency": c.get("currencyCode"),
                })
        if accounts:
            return accounts
    except Exception as e:
        log.warning("listAccessibleCustomers không dùng được (%s), thử customer_client dưới MCC %s", e, MCC_ID)

    rows = google_query(
        MCC_ID,
        """
        SELECT customer_client.id, customer_client.descriptive_name, customer_client.currency_code
        FROM customer_client
        WHERE customer_client.manager = FALSE AND customer_client.status = 'ENABLED'
        """,
    )
    return [
        {
            "id": str(r["customerClient"]["id"]),
            "name": r["customerClient"].get("descriptiveName"),
            "currency": r["customerClient"].get("currencyCode"),
        }
        for r in rows
    ]


def lay_geo_map(customer_id: str) -> dict[str, str]:
    """Lấy bảng ánh xạ geoTargetConstants/xxxx -> mã quốc gia ISO (AU, BR, US...)."""
    rows = google_query(
        customer_id,
        """
        SELECT geo_target_constant.resource_name, geo_target_constant.country_code
        FROM geo_target_constant
        WHERE geo_target_constant.target_type = 'Country'
        """,
    )
    return {
        r["geoTargetConstant"]["resourceName"]: r["geoTargetConstant"]["countryCode"]
        for r in rows
        if r.get("geoTargetConstant", {}).get("resourceName")
        and r.get("geoTargetConstant", {}).get("countryCode")
    }


def date_chunks(start, end, days: int = 7):
    cur = start
    while cur <= end:
        yield cur, min(cur + timedelta(days=days - 1), end)
        cur += timedelta(days=days)


GAQL_AD_GROUP_AD = """
    SELECT campaign.id, campaign.name, ad_group.id, ad_group.name,
           ad_group_ad.ad.id, ad_group_ad.ad.name,
           segments.date, segments.geo_target_country,
           metrics.cost_micros, metrics.impressions, metrics.clicks,
           metrics.conversions, metrics.conversions_value
    FROM ad_group_ad
    WHERE segments.date BETWEEN '{s}' AND '{e}'
"""


def lay_google_account(acc: dict, start, end, geo_map: dict[str, str]) -> pd.DataFrame:
    rows = []
    for s, e in date_chunks(start, end):
        for it in google_query(acc["id"], GAQL_AD_GROUP_AD.format(s=s, e=e)):
            m = it.get("metrics", {})
            geo = it.get("segments", {}).get("geoTargetCountry")
            conv = m.get("conversions")
            rows.append({
                "report_date": it["segments"]["date"],
                "platform": "google",
                "account_id": acc["id"],
                "account_name": acc.get("name"),
                "account_currency": acc.get("currency"),
                "campaign_id": it["campaign"]["id"],
                "campaign_name": it["campaign"].get("name"),
                "adset_id": it["adGroup"]["id"],
                "adset_name": it["adGroup"].get("name"),
                "ad_id": it["adGroupAd"]["ad"]["id"],
                "ad_name": it["adGroupAd"]["ad"].get("name"),
                "country_code": geo_map.get(geo, geo),
                "spend": int(m.get("costMicros", 0)) / 1_000_000,
                "impressions": int(m.get("impressions", 0)),
                "clicks": int(m.get("clicks", 0)),
                "installs": int(round(float(conv))) if conv is not None else None,
                "purchases": None,  # Google Ads mock trả tổng conversions, không tách riêng số lượt purchase
                "purchase_value": float(m.get("conversionsValue", 0.0)),
            })
    return pd.DataFrame(rows)


def lay_google(start, end, accounts: list[dict]):
    if not accounts:
        df = pd.DataFrame()
        df["ingested_at"] = datetime.now(timezone.utc)
        return df, []

    geo_map = lay_geo_map(accounts[0]["id"])
    frames, failed = [], []
    for acc in accounts:
        try:
            df = lay_google_account(acc, start, end, geo_map)
            if not df.empty:
                frames.append(df)
            log.info("Google %-36s xong, %d dòng", acc.get("name"), len(df))
        except Exception as e:                   # 1 account lỗi không làm hỏng cả job
            log.error("Google %s lỗi: %s", acc.get("name"), e)
            failed.append(acc["id"])
    out = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    out["ingested_at"] = datetime.now(timezone.utc)
    return out, failed
