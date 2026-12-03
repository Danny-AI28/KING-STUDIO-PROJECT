import logging
import os
import sys
from datetime import datetime, timedelta

import pendulum
from airflow import DAG
from airflow.sdk import Asset, Param, task

# Khai báo đường dẫn để Python tìm thấy package customer_behavior trong dags/
DAGS_DIR = os.path.dirname(os.path.abspath(__file__))
if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)

from common.alerts import on_failure_discord_alert
from customer_behavior.extract import extract_all
from customer_behavior.Load_bronze import load_all_to_s3_bronze
from customer_behavior.Load_silver import (
    load_all_to_redshift_silver,
    reload_env,
    validate_silver,
)

logger = logging.getLogger(__name__)

BASE_DIR = os.path.dirname(DAGS_DIR)
DATA_DIR = os.path.join(BASE_DIR, "data", "ga4")
SQL_DIR = os.path.join(DAGS_DIR, "sql")
TZ_VN = "Asia/Ho_Chi_Minh"

# Asset phát ra khi Silver Behavior qua kiểm tra chất lượng -> kích hoạt DAG Gold
BEHAVIOR_SILVER_ASSET = Asset("redshift://default-workgroup:5439/dev/public/flat_events")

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
# AIRFLOW DAG 1: CUSTOMER BEHAVIOR (EXTRACT -> S3 BRONZE -> REDSHIFT SILVER)
# -------------------------------------------------------------------------
with DAG(
    dag_id="customer_behavior_etl",
    default_args=default_args,
    description="ETL Customer Behavior GA4 events -> S3 Bronze -> Redshift Silver (incremental + DQ)",
    schedule="0 6 * * *",  # 06:00 sáng giờ VN mỗi ngày
    start_date=pendulum.datetime(2026, 11, 1, tz=TZ_VN),
    catchup=False,
    max_active_runs=1,
    tags=["behavior", "ga4", "bronze", "silver", "redshift"],
    params={
        "run_date": Param(
            default=None,
            type=["null", "string"],
            title="Ngày cần chạy (YYYYMMDD)",
            description="Nhập dạng YYYYMMDD (vd: 20261130). Để trống = lấy ngày chạy mặc định.",
        ),
        "full_refresh": Param(
            default=False,
            type="boolean",
            title="Chạy lại toàn bộ bảng Silver",
            description="Mặc định tắt (chỉ cập nhật theo run_date). Bật nếu muốn dựng lại toàn bộ lịch sử.",
        ),
        "skip_extract": Param(
            default=False,
            type="boolean",
            title="Bỏ qua Extract & Bronze",
            description="Bật nếu dữ liệu ngày đó đã có sẵn trên S3 Bronze và chỉ muốn chạy lại tầng Silver.",
        ),
    },
) as dag:

    @task
    def resolve_run_date(params=None, **context) -> dict:
        """Xác định ngày chạy (YYYYMMDD) và các cờ từ Trigger UI hoặc lịch chạy."""
        params = params or {}
        raw_date = params.get("run_date")
        if raw_date and str(raw_date).strip():
            run_date = str(raw_date).strip()
            datetime.strptime(run_date, "%Y%m%d")
        else:
            dag_run = context.get("dag_run")
            if dag_run and getattr(dag_run, "run_type", None) == "scheduled" and context.get("ds_nodash"):
                run_date = context["ds_nodash"]
            else:
                run_date = (pendulum.now(TZ_VN) - timedelta(days=1)).strftime("%Y%m%d")

        cfg = {
            "run_date": run_date,
            "full_refresh": bool(params.get("full_refresh", False)),
            "skip_extract": bool(params.get("skip_extract", False)),
        }
        logger.info("Cấu hình chạy behavior ETL: %s", cfg)
        return cfg

    @task
    def extract_ga4_events(run_cfg: dict) -> dict:
        """Giai đoạn 1: Trích xuất dữ liệu thô từ BigQuery GA4 -> Parquet local."""
        if run_cfg.get("skip_extract"):
            logger.info("Bỏ qua Extract (skip_extract=True).")
            return {**run_cfg, "extracted_files": []}

        files = extract_all(DATA_DIR, run_date=run_cfg["run_date"])
        logger.info("Extract hoàn tất: %d files.", len(files))
        return {**run_cfg, "extracted_files": files}

    @task
    def load_ga4_to_bronze(extract_result: dict) -> dict:
        """Giai đoạn 2: Append dữ liệu Parquet thô lên S3 Bronze."""
        if extract_result.get("skip_extract"):
            logger.info("Bỏ qua Load Bronze (skip_extract=True).")
            return {**extract_result, "loaded_files": []}

        loaded = load_all_to_s3_bronze(in_dir=DATA_DIR, run_date=extract_result["run_date"])
        logger.info("Load Bronze S3 hoàn tất: %d files.", len(loaded))
        return {**extract_result, "loaded_files": loaded}

    @task
    def load_ga4_to_silver(bronze_result: dict) -> dict:
        """Giai đoạn 3: Cập nhật Incremental Redshift Silver (flat_events + 10 bảng event SQL)."""
        res = load_all_to_redshift_silver(
            run_date=bronze_result["run_date"],
            sql_dir=SQL_DIR,
            full_refresh=bool(bronze_result.get("full_refresh", False)),
        )
        logger.info("Load Silver hoàn tất: %s", res)
        return res

    @task(outlets=[BEHAVIOR_SILVER_ASSET])
    def validate_behavior_silver(silver_result: dict) -> dict:
        """Giai đoạn 4: Kiểm tra Data Quality & đối soát Bronze vs Silver ngày chạy."""
        summary = validate_silver(silver_result)
        logger.info("Data Quality PASS: %s", summary)
        return summary

    # Luồng thực thi tuần tự 1 đường thẳng
    cfg = resolve_run_date()
    step_1 = extract_ga4_events(cfg)
    step_2 = load_ga4_to_bronze(step_1)
    step_3 = load_ga4_to_silver(step_2)
    validate_behavior_silver(step_3)
