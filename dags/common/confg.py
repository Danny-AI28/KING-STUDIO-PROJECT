import os
from datetime import datetime, timedelta

import pendulum
from airflow.sdk import Asset
from dotenv import load_dotenv

from common.alerts import on_failure_discord_alert

DAGS_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BASE_DIR = os.path.dirname(DAGS_DIR)
TZ_VN = "Asia/Ho_Chi_Minh"

BEHAVIOR_SILVER_ASSET = Asset("redshift://default-workgroup:5439/dev/public/flat_events")
ADS_SILVER_ASSET = Asset("redshift://default-workgroup:5439/dev/ads/fact_ad_country_daily")
GOLD_MART_ASSET = Asset("redshift://default-workgroup:5439/dev/gold/ua_roas_daily")


def reload_env() -> None:
    """Nạp lại .env để Celery worker luôn nhận cấu hình mới nhất."""
    for candidate in (os.path.join(BASE_DIR, ".env"), "/opt/airflow/.env"):
        if os.path.exists(candidate):
            load_dotenv(candidate, override=True)


def require_any_env(key_groups: list[tuple[str, ...]], stage_name: str) -> None:
    missing = ["/".join(g) for g in key_groups if not any(os.environ.get(k) for k in g)]
    if missing:
        raise ValueError(f"Thiếu biến môi trường cho bước {stage_name}: {', '.join(missing)}.")


def build_default_args(
    owner: str = "data_platform",
    retries: int = 1,
    retry_minutes: int = 5,
    timeout_minutes: int = 30,
) -> dict:
    return {
        "owner": owner,
        "depends_on_past": False,
        "email_on_failure": False,
        "email_on_retry": False,
        "retries": retries,
        "retry_delay": timedelta(minutes=retry_minutes),
        "execution_timeout": timedelta(minutes=timeout_minutes),
        "on_failure_callback": on_failure_discord_alert,
    }


def resolve_vn_run_date(context: dict, raw_date: str | None = None, date_fmt: str = "%Y-%m-%d"):
    """Tính ngày chạy theo giờ VN (fix lỗi context['ds'] bị lùi theo UTC lúc 06:00 VN)."""
    if raw_date and str(raw_date).strip():
        return datetime.strptime(str(raw_date).strip(), date_fmt).date()

    dag_run = context.get("dag_run")
    interval_start = context.get("data_interval_start")
    if dag_run and getattr(dag_run, "run_type", None) == "scheduled" and interval_start:
        return pendulum.instance(interval_start).in_timezone(TZ_VN).date()

    return (pendulum.now(TZ_VN) - timedelta(days=1)).date()