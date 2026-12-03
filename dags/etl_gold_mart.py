import logging
import os
import sys
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.sdk import Asset, Param, task

# Khai báo đường dẫn để Python tìm thấy package gold/ trong dags/
DAGS_DIR = os.path.dirname(os.path.abspath(__file__))
if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)

from common.alerts import on_failure_discord_alert
from gold.mart_builder import (
    check_data_contract,
    reload_env,
    resolve_silver_date_bounds,
    run_gold_sql,
    send_discord_alert,
)

logger = logging.getLogger(__name__)
TZ_VN = "Asia/Ho_Chi_Minh"

# Hai Asset đầu ra từ DAG 1 (Behavior) và DAG 2 (Marketing)
BEHAVIOR_SILVER_ASSET = Asset("redshift://default-workgroup:5439/dev/public/flat_events")
ADS_SILVER_ASSET = Asset("redshift://default-workgroup:5439/dev/ads/fact_ad_country_daily")
GOLD_MART_ASSET = Asset("redshift://default-workgroup:5439/dev/gold/ua_roas_daily")

reload_env()

default_args = {
    "owner": "data_platform",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": on_failure_discord_alert,
}

# -------------------------------------------------------------------------
# AIRFLOW DAG 3: GOLD MART BUILD, DATA CONTRACT & OBSERVABILITY ALERT
# -------------------------------------------------------------------------
with DAG(
    dag_id="gold_mart_build",
    default_args=default_args,
    description="Dựng tầng Gold Mart (ua_roas, user_daily, reconciliation, cohort D7, cost_monitoring) + Data Contract",
    schedule=(BEHAVIOR_SILVER_ASSET & ADS_SILVER_ASSET),
    start_date=pendulum.datetime(2026, 11, 1, tz=TZ_VN),
    catchup=False,
    max_active_runs=1,
    tags=["gold", "mart", "roas", "cohort", "data-contract", "redshift"],
    params={
        "start_date": Param(
            default=None,
            type=["null", "string"],
            title="Từ ngày (YYYY-MM-DD)",
            description="Để trống = tự lấy theo dải ngày hiện có ở tầng Silver.",
        ),
        "end_date": Param(
            default=None,
            type=["null", "string"],
            title="Đến ngày (YYYY-MM-DD)",
            description="Để trống = tự lấy ngày mới nhất ở tầng Silver.",
        ),
        "enforce_sla": Param(
            default=False,
            type="boolean",
            title="Bắt buộc đạt SLA trước 08:30 VN",
            description="Bật nếu muốn fail pipeline khi chạy trễ sau 08:30 sáng giờ Việt Nam.",
        ),
    },
) as dag:

    @task
    def resolve_gold_window(params=None) -> dict:
        """Xác định khoảng ngày [start_date, end_date] cần tổng hợp cho tầng Gold."""
        params = params or {}
        s_param = params.get("start_date")
        e_param = params.get("end_date")

        if s_param and e_param:
            start_d, end_d = str(s_param).strip(), str(e_param).strip()
        else:
            start_d, end_d = resolve_silver_date_bounds()

        cfg = {
            "start_date": start_d,
            "end_date": end_d,
            "enforce_sla": bool(params.get("enforce_sla", False)),
        }
        logger.info("Khoảng ngày build Gold Mart: %s", cfg)
        return cfg

    @task
    def build_ua_roas_daily(cfg: dict) -> dict:
        """Dựng gold.ua_roas_daily (chi phí, installs, CPI, Ads ROAS theo game/kênh/quốc gia/campaign)."""
        res = run_gold_sql("ua_roas_daily.sql", "gold.ua_roas_daily", cfg["start_date"], cfg["end_date"])
        return {**res, "cfg": cfg}

    @task
    def build_user_daily(cfg: dict) -> dict:
        """Dựng gold.user_daily (DAU, new users, sessions, level win rate, IAP & Ad revenue)."""
        return run_gold_sql("user_daily.sql", "gold.user_daily", cfg["start_date"], cfg["end_date"])

    @task
    def build_cohort_roas_d7(cfg: dict) -> dict:
        """Dựng gold.cohort_roas_d7 (tổng hợp cohort install -> retention D7 & ROAS D0/D7)."""
        return run_gold_sql("cohort_roas_d7.sql", "gold.cohort_roas_d7")

    @task
    def build_cost_monitoring(cfg: dict) -> dict:
        """Dựng gold.cost_monitoring (phát hiện biến động spend >= 30% so với trung bình 7 ngày)."""
        return run_gold_sql("cost_monitoring.sql", "gold.cost_monitoring")

    @task
    def build_revenue_reconciliation(ua_res: dict, user_res: dict) -> dict:
        """Dựng gold.game_revenue_reconciliation_daily (đối soát revenue 2 nguồn Ads vs GA4)."""
        cfg = ua_res["cfg"]
        res = run_gold_sql(
            "game_revenue_reconciliation_daily.sql",
            "gold.game_revenue_reconciliation_daily",
            cfg["start_date"],
            cfg["end_date"],
        )
        return {**res, "cfg": cfg}

    @task
    def check_gold_data_contract(
        reconcile_res: dict,
        cohort_res: dict,
        cost_res: dict,
    ) -> dict:
        """Kiểm tra Data Contract (đủ bảng, > 0 dòng, khớp tổng spend Silver vs Gold, SLA 08:30)."""
        cfg = reconcile_res["cfg"]
        return check_data_contract(cfg["start_date"], cfg["end_date"], enforce_sla=cfg["enforce_sla"])

    @task(outlets=[GOLD_MART_ASSET])
    def notify_pipeline_status(contract: dict) -> dict:
        """Gửi báo cáo tổng kết Gold Mart & trạng thái SLA qua Discord (nếu cấu hình)."""
        sla_icon = "✅" if contract["sla_met_before_0830"] else "⚠️"
        msg = (
            f"📊 **King Studio Gold Mart Ready** ({contract['start_date']} ➔ {contract['end_date']})\n"
            f"• {sla_icon} SLA trước 08:30 VN: `{contract['sla_met_before_0830']}`\n"
            f"• 💰 Tổng Ads Spend: `${contract['gold_spend_usd']:,.2f}` | Cảnh báo bất thường: `{contract['cost_anomalies_latest_day']}`\n"
            f"• 🎮 GA4 mới nhất ({contract['latest_behavior_date']}): DAU `{contract['latest_dau']:,}` | Revenue `${contract['latest_behavior_revenue_usd']:,.2f}`\n"
            f"• 🗂️ Số dòng các bảng Gold: `{contract['table_counts']}`"
        )
        sent = send_discord_alert(msg)
        return {**contract, "discord_sent": sent}

    # -------------------------------------------------------------------------
    # LIÊN KẾT CÁC TASK (KHÔNG ĐƯỜNG CHÉO):
    # resolve -> [4 bảng song song] -> reconciliation -> data_contract -> notify
    # -------------------------------------------------------------------------
    cfg = resolve_gold_window()
    ua_res = build_ua_roas_daily(cfg)
    user_res = build_user_daily(cfg)
    cohort_res = build_cohort_roas_d7(cfg)
    cost_res = build_cost_monitoring(cfg)
    reconcile_res = build_revenue_reconciliation(ua_res, user_res)
    contract_res = check_gold_data_contract(reconcile_res, cohort_res, cost_res)
    notify_pipeline_status(contract_res)
