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

log = logging.getLogger("google_etl")

GOOGLE_BASE = os.environ.get("GOOGLE_BASE", "https://googleads.huydata.com/v18").rstrip("/")
MCC_ID = os.environ.get("GOOGLE_LOGIN_CUSTOMER_ID", "9990001111")
RETRY_HTTP = {429, 500, 502, 503, 504}
GOOGLE_COLUMNS = [
    "report_date", "platform", "account_id", "account_name", "account_currency",
    "campaign_id", "campaign_name", "adset_id", "adset_name", "ad_id", "ad_name",
    "country_code", "spend", "impressions", "clicks", "installs", "purchases",
    "purchase_value",
]

GAQL_AD_GROUP_AD = """
    SELECT campaign.id, campaign.name, ad_group.id, ad_group.name,
           ad_group_ad.ad.id, ad_group_ad.ad.name,
           segments.date, segments.geo_target_country,
           metrics.cost_micros, metrics.impressions, metrics.clicks,
           metrics.conversions, metrics.conversions_value
    FROM ad_group_ad
    WHERE segments.date BETWEEN '{s}' AND '{e}'
"""

_tok = {"value": None, "exp": 0.0}
session = requests.Session()


def _google_dev_token() -> str:
    dev = os.environ.get("GOOGLE_DEVELOPER_TOKEN") or os.environ.get("GOOGLE_DEV_TOKEN")
    if not dev:
        raise ValueError("Thiếu biến môi trường GOOGLE_DEVELOPER_TOKEN trong .env")
    return dev


def _has_oauth_refresh() -> bool:
    return all(os.environ.get(k) for k in ("GOOGLE_CLIENT_ID", "GOOGLE_CLIENT_SECRET", "GOOGLE_REFRESH_TOKEN"))


def google_token() -> str:
    """Ưu tiên OAuth refresh token (tự cấp mới khi sắp hết hạn); ngược lại dùng access token tĩnh."""
    if _has_oauth_refresh():
        if time.time() > _tok["exp"] - 60:
            r = session.post(
                "https://oauth2.googleapis.com/token",
                data={
                    "client_id": os.environ["GOOGLE_CLIENT_ID"],
                    "client_secret": os.environ["GOOGLE_CLIENT_SECRET"],
                    "refresh_token": os.environ["GOOGLE_REFRESH_TOKEN"],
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
        raise ValueError("Thiếu GOOGLE_ACCESS_TOKEN (hoặc bộ OAuth refresh token) trong .env")
    return direct


def google_headers() -> dict[str, str]:
    return {
        "Authorization": f"Bearer {google_token()}",
        "developer-token": _google_dev_token(),
        "login-customer-id": MCC_ID,
        "Content-Type": "application/json",
    }


def _google_request(method: str, url: str, json_body: dict | None = None, max_retry: int = 3, timeout: int = 60):
    """Hàm HTTP dùng chung cho cả GET và POST searchStream, có retry/backoff + refresh 401."""
    for attempt in range(max_retry):
        wait = min(60, 10 * 2 ** attempt)
        try:
            r = session.request(method, url, headers=google_headers(), json=json_body, timeout=timeout)
        except requests.RequestException as e:
            log.warning("Google lỗi mạng (%s), thử lại sau %ss (%d/%d)", e, wait, attempt + 1, max_retry)
            time.sleep(wait)
            continue

        if r.status_code == 200:
            return r.json()
        if r.status_code == 401 and _has_oauth_refresh():
            log.warning("Google HTTP 401, xóa cache token để refresh lại.")
            _tok["exp"] = 0.0
            continue
        if r.status_code in RETRY_HTTP:
            try:
                wait = min(60.0, float(r.headers.get("Retry-After") or wait))
            except ValueError:
                pass
            log.warning("Google HTTP %s, chờ %ss", r.status_code, wait)
            time.sleep(wait)
            continue
        raise RuntimeError(f"Google báo lỗi HTTP {r.status_code}: {r.text[:300]}")

    raise RuntimeError(f"Hết {max_retry} lần thử gọi Google: {url}")


def google_query(customer_id: str, gaql: str, max_retry: int = 3) -> list[dict]:
    """POST GAQL tới searchStream và giải nén các batch results thành list dòng."""
    url = f"{GOOGLE_BASE}/customers/{customer_id}/googleAds:searchStream"
    chunks = _google_request("POST", url, json_body={"query": gaql}, max_retry=max_retry, timeout=120)
    return [row for goi in chunks for row in goi.get("results", [])]


def lay_accounts() -> list[dict]:
    """Lấy danh sách tài khoản quảng cáo qua listAccessibleCustomers (fallback sang MCC customer_client)."""
    accounts: list[dict] = []
    try:
        res = _google_request("GET", f"{GOOGLE_BASE}/customers:listAccessibleCustomers")
        for rn in res.get("resourceNames", []):
            cid = rn.split("/")[-1]
            rows = google_query(cid, "SELECT customer.id, customer.descriptive_name, customer.currency_code FROM customer")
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
        log.warning("listAccessibleCustomers không dùng được (%s), fallback sang MCC %s", e, MCC_ID)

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


def _lay_geo_map_safe(accounts: list[dict]) -> dict[str, str]:
    """Thử lấy geo_map lần lượt qua các account (tránh sập cả job nếu accounts[0] lỗi)."""
    for cid in [acc["id"] for acc in accounts] + [MCC_ID]:
        try:
            geo_map = lay_geo_map(cid)
            if geo_map:
                return geo_map
        except Exception as e:
            log.warning("Không lấy được geo_map từ customer %s (%s), thử account kế tiếp...", cid, e)
    raise RuntimeError("Không lấy được bảng ánh xạ quốc gia geo_target_constant từ bất kỳ account nào.")


def date_chunks(start, end, days: int = 7):
    cur = start
    while cur <= end:
        yield cur, min(cur + timedelta(days=days - 1), end)
        cur += timedelta(days=days)


def lay_google_account(acc: dict, start, end, geo_map: dict[str, str]) -> list[dict]:
    """Kéo dữ liệu quảng cáo của 1 tài khoản Google Ads theo từng khúc 7 ngày."""
    rows: list[dict] = []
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
                "adset_id": it["adGroup"]["id"],      # Google gọi là adGroup, chuẩn hóa sang adset
                "adset_name": it["adGroup"].get("name"),
                "ad_id": it["adGroupAd"]["ad"]["id"],
                "ad_name": it["adGroupAd"]["ad"].get("name"),
                "country_code": geo_map.get(geo, geo),
                "spend": int(m.get("costMicros", 0)) / 1_000_000,
                "impressions": int(m.get("impressions", 0)),
                "clicks": int(m.get("clicks", 0)),
                "installs": int(round(float(conv))) if conv is not None else None,
                "purchases": None,                    # Google chỉ trả tổng conversions, không tách purchase
                "purchase_value": float(m.get("conversionsValue", 0.0)),
            })
    return rows


def lay_google(start, end, accounts: list[dict]) -> tuple[pd.DataFrame, list[str]]:
    """Điểm vào chính: trích xuất toàn bộ accounts Google Ads -> (df, danh_sách_id_lỗi)."""
    if not accounts:
        df = pd.DataFrame(columns=GOOGLE_COLUMNS)
        df["ingested_at"] = datetime.now(timezone.utc)
        return df, []

    geo_map = _lay_geo_map_safe(accounts)
    all_rows: list[dict] = []
    failed: list[str] = []

    for acc in accounts:
        try:
            rows = lay_google_account(acc, start, end, geo_map)
            all_rows.extend(rows)
            log.info("Google %-36s xong, %d dòng", acc.get("name"), len(rows))
        except Exception as e:
            log.error("Google %s lỗi: %s", acc.get("name"), e)
            failed.append(str(acc["id"]))

    df = pd.DataFrame(all_rows, columns=GOOGLE_COLUMNS)
    df["ingested_at"] = datetime.now(timezone.utc)
    return df, failed