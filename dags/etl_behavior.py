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
    BASE_DIR,
    BEHAVIOR_SILVER_ASSET,
    TZ_VN,
    build_default_args,
    reload_env,
    resolve_vn_run_date,
)

logger = logging.getLogger(__name__)
DATA_DIR = os.path.join(BASE_DIR, "data", "ga4")
SQL_DIR = os.path.join(DAGS_DIR, "sql")

with DAG(
    dag_id="customer_behavior_etl",
    default_args=build_default_args(owner="data_platform", retries=1, retry_minutes=5),
    description="ETL Customer Behavior GA4 events -> S3 Bronze -> Redshift Silver (incremental + DQ)",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz=TZ_VN),
    catchup=False,
    max_active_runs=1,
    tags=["behavior", "ga4", "bronze", "silver", "redshift"],
    params={
        "run_date": Param(default=None, type=["null", "string"], title="Ngày cần chạy (YYYYMMDD)"),
        "full_refresh": Param(default=False, type="boolean", title="Chạy lại toàn bộ bảng Silver"),
        "skip_extract": Param(default=False, type="boolean", title="Bỏ qua Extract & Bronze"),
    },
) as dag:

    @task
    def resolve_run_date(params=None, **context) -> dict:
        params = params or {}
        run_dt = resolve_vn_run_date(context, params.get("run_date"), date_fmt="%Y%m%d")
        cfg = {
            "run_date": run_dt.strftime("%Y%m%d"),
            "full_refresh": bool(params.get("full_refresh", False)),
            "skip_extract": bool(params.get("skip_extract", False)),
        }
        logger.info("Cấu hình behavior ETL: %s", cfg)
        return cfg

    @task
    def extract_ga4_events(run_cfg: dict) -> dict:
        if run_cfg.get("skip_extract"):
            return {**run_cfg, "extracted_files": []}
        reload_env()
        from customer_behavior.extract import extract_all

        files = extract_all(DATA_DIR, run_date=run_cfg["run_date"])
        return {**run_cfg, "extracted_files": files}

    @task
    def load_ga4_to_bronze(extract_result: dict) -> dict:
        if extract_result.get("skip_extract"):
            return {**extract_result, "loaded_files": []}
        reload_env()
        from customer_behavior.Load_bronze import load_all_to_s3_bronze

        loaded = load_all_to_s3_bronze(in_dir=DATA_DIR, run_date=extract_result["run_date"])
        return {**extract_result, "loaded_files": loaded}

    @task
    def load_ga4_to_silver(bronze_result: dict) -> dict:
        reload_env()
        from customer_behavior.Load_silver import load_all_to_redshift_silver

        return load_all_to_redshift_silver(
            run_date=bronze_result["run_date"],
            sql_dir=SQL_DIR,
            full_refresh=bool(bronze_result.get("full_refresh", False)),
        )

    @task(outlets=[BEHAVIOR_SILVER_ASSET])
    def validate_behavior_silver(silver_result: dict) -> dict:
        reload_env()
        from customer_behavior.Load_silver import validate_silver

        summary = validate_silver(silver_result)
        logger.info("Data Quality PASS: %s", summary)
        return summary

    cfg = resolve_run_date()
    validate_behavior_silver(load_ga4_to_silver(load_ga4_to_bronze(extract_ga4_events(cfg))))