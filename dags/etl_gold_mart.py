import logging
import os
import sys

import pendulum
from airflow import DAG
from airflow.sdk import Param, task

DAGS_DIR = os.path.dirname(os.path.abspath(__file__))
if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)

from common.config import (
    ADS_SILVER_ASSET,
    BEHAVIOR_SILVER_ASSET,
    GOLD_MART_ASSET,
    TZ_VN,
    build_default_args,
    reload_env,
)

logger = logging.getLogger(__name__)

with DAG(
    dag_id="gold_mart_build",
    default_args=build_default_args(owner="data_platform", retries=1, retry_minutes=5),
    description="Dựng 5 bảng Gold Mart + Data Contract + Discord SLA 08:30 VN",
    schedule=(BEHAVIOR_SILVER_ASSET & ADS_SILVER_ASSET),
    start_date=pendulum.datetime(2026, 11, 1, tz=TZ_VN),
    catchup=False,
    max_active_runs=1,
    tags=["gold", "mart", "roas", "cohort", "data-contract", "redshift"],
    params={
        "start_date": Param(default=None, type=["null", "string"], title="Từ ngày (YYYY-MM-DD)"),
        "end_date": Param(default=None, type=["null", "string"], title="Đến ngày (YYYY-MM-DD)"),
        "enforce_sla": Param(default=False, type="boolean", title="Bắt buộc đạt SLA trước 08:30 VN"),
    },
) as dag:

    @task
    def resolve_gold_window(params=None) -> dict:
        params = params or {}
        s_param, e_param = params.get("start_date"), params.get("end_date")
        if s_param and e_param:
            start_d, end_d = str(s_param).strip(), str(e_param).strip()
        else:
            reload_env()
            from gold.mart_builder import resolve_silver_date_bounds
            start_d, end_d = resolve_silver_date_bounds()
        return {"start_date": start_d, "end_date": end_d, "enforce_sla": bool(params.get("enforce_sla", False))}

    @task
    def build_ua_roas_daily(cfg: dict) -> dict:
        from gold.mart_builder import run_gold_sql
        return {**run_gold_sql("ua_roas_daily.sql", "gold.ua_roas_daily", cfg["start_date"], cfg["end_date"]), "cfg": cfg}

    @task
    def build_user_daily(cfg: dict) -> dict:
        from gold.mart_builder import run_gold_sql
        return run_gold_sql("user_daily.sql", "gold.user_daily", cfg["start_date"], cfg["end_date"])

    @task
    def build_cohort_roas_d7(cfg: dict) -> dict:
        from gold.mart_builder import run_gold_sql
        return run_gold_sql("cohort_roas_d7.sql", "gold.cohort_roas_d7")

    @task
    def build_cost_monitoring(cfg: dict) -> dict:
        from gold.mart_builder import run_gold_sql
        return run_gold_sql("cost_monitoring.sql", "gold.cost_monitoring")

    @task
    def build_revenue_reconciliation(ua_res: dict, user_res: dict) -> dict:
        from gold.mart_builder import run_gold_sql
        cfg = ua_res["cfg"]
        return {**run_gold_sql("game_revenue_reconciliation_daily.sql", "gold.game_revenue_reconciliation_daily", cfg["start_date"], cfg["end_date"]), "cfg": cfg}

    @task
    def check_gold_data_contract(reconcile_res: dict, cohort_res: dict, cost_res: dict) -> dict:
        from gold.mart_builder import check_data_contract
        cfg = reconcile_res["cfg"]
        return check_data_contract(cfg["start_date"], cfg["end_date"], enforce_sla=cfg["enforce_sla"])

    @task(outlets=[GOLD_MART_ASSET])
    def notify_pipeline_status(contract: dict) -> dict:
        from common.alerts import send_discord_alert
        sla_icon = "✅" if contract["sla_met_before_0830"] else "⚠️"
        msg = (
            f"📊 **King Studio Gold Mart Ready** ({contract['start_date']} ➔ {contract['end_date']})\n"
            f"• {sla_icon} SLA trước 08:30 VN: `{contract['sla_met_before_0830']}`\n"
            f"• 💰 Tổng Ads Spend: `${contract['gold_spend_usd']:,.2f}` | Cảnh báo bất thường: `{contract['cost_anomalies_latest_day']}`\n"
            f"• 🎮 GA4 mới nhất ({contract['latest_behavior_date']}): DAU `{contract['latest_dau']:,}` | Revenue `${contract['latest_behavior_revenue_usd']:,.2f}`\n"
            f"• 🗂️ Số dòng các bảng Gold: `{contract['table_counts']}`"
        )
        return {**contract, "discord_sent": send_discord_alert(msg)}

    cfg = resolve_gold_window()
    ua_res = build_ua_roas_daily(cfg)
    user_res = build_user_daily(cfg)
    cohort_res = build_cohort_roas_d7(cfg)
    cost_res = build_cost_monitoring(cfg)
    reconcile_res = build_revenue_reconciliation(ua_res, user_res)
    notify_pipeline_status(check_gold_data_contract(reconcile_res, cohort_res, cost_res))