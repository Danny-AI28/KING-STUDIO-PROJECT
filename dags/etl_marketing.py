import contextlib
import logging
import os
import sys
from datetime import date, timedelta

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.sdk import Param, task

DAGS_DIR = os.path.dirname(os.path.abspath(__file__))
if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)

from common.config import (
    ADS_SILVER_ASSET,
    BASE_DIR,
    TZ_VN,
    build_default_args,
    reload_env,
    require_any_env,
    resolve_vn_run_date,
)

logger = logging.getLogger(__name__)
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
TRANSFORM_DIR = os.path.join(BASE_DIR, "data", "transform")
LOOKBACK_DAYS_DEFAULT = 3


@contextlib.contextmanager
def _working_dir(path: str):
    prev = os.getcwd()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(prev)


def _save_raw_parquet(df, platform: str) -> tuple[str, int]:
    os.makedirs(RAW_DIR, exist_ok=True)
    out_path = os.path.join(RAW_DIR, f"{platform}.parquet")
    tmp_path = f"{out_path}.tmp"
    try:
        df.to_parquet(tmp_path, index=False)
        os.replace(tmp_path, out_path)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise
    return out_path, len(df)


def _run_extract(run_cfg: dict, platform: str, env_groups: list[tuple[str, ...]], fetch_fn) -> dict:
    """Khung dùng chung cho 3 kênh extract: check skip -> nạp env -> gọi API -> lưu parquet atomic."""
    raw_path = os.path.join(RAW_DIR, f"{platform}.parquet")
    if run_cfg.get("skip_extract") and os.path.exists(raw_path):
        logger.info("Bỏ qua extract %s, dùng file sẵn có: %s", platform, raw_path)
        return {"platform": platform, "path": raw_path, "skipped": True}

    reload_env()
    require_any_env(env_groups, f"extract_{platform}")
    start_dt = date.fromisoformat(run_cfg["start_date"])
    end_dt = date.fromisoformat(run_cfg["end_date"])
    logger.info("=== EXTRACT %s (%s -> %s) ===", platform.upper(), start_dt, end_dt)

    with _working_dir(BASE_DIR):
        df, failed = fetch_fn(start_dt, end_dt)

    if failed:
        logger.warning("Một số account %s lỗi: %s", platform, failed)
        if df.empty:
            raise RuntimeError(f"Toàn bộ account {platform} thất bại: {failed}")

    path, n_rows = _save_raw_parquet(df, platform)
    return {"platform": platform, "path": path, "rows": n_rows, "failed": failed, "skipped": False}


with DAG(
    dag_id="ads_fact_daily",
    description="Meta/TikTok/Google ads -> transform -> S3 -> Redshift (lookback 3 ngày)",
    start_date=pendulum.datetime(2026, 11, 1, tz=TZ_VN),
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=build_default_args(owner="duong", retries=2, retry_minutes=10),
    tags=["ads", "marketing", "etl", "s3", "redshift"],
    params={
        "end_date": Param(default=None, type=["null", "string"], title="Ngày kết thúc (YYYY-MM-DD)"),
        "lookback_days": Param(default=LOOKBACK_DAYS_DEFAULT, type="integer", minimum=1, maximum=90, title="Số ngày lookback"),
        "skip_extract": Param(default=False, type="boolean", title="Bỏ qua Extract"),
    },
) as dag:

    @task
    def resolve_date_range(params=None, **context) -> dict:
        params = params or {}
        lookback = int(params.get("lookback_days") or LOOKBACK_DAYS_DEFAULT)
        end_dt = resolve_vn_run_date(context, params.get("end_date"), date_fmt="%Y-%m-%d")
        start_dt = end_dt - timedelta(days=lookback - 1)
        cfg = {
            "start_date": start_dt.isoformat(),
            "end_date": end_dt.isoformat(),
            "lookback_days": lookback,
            "skip_extract": bool(params.get("skip_extract", False)),
        }
        logger.info("Cấu hình marketing ETL: %s", cfg)
        return cfg

    @task
    def extract_meta(run_cfg: dict) -> dict:
        from marketing.extract_meta import lay_meta  # Đã sửa đúng tên file extract_meta.py

        return _run_extract(
            run_cfg, "meta", [("META_ACCESS_TOKEN", "META_TOKEN")],
            lambda s, e: lay_meta(s, e, return_failed=True),
        )

    @task
    def extract_tiktok(run_cfg: dict) -> dict:
        from marketing.extract_tiktok import lay_advertisers, lay_tiktok

        return _run_extract(
            run_cfg, "tiktok", [("TIKTOK_ACCESS_TOKEN", "TIKTOK_TOKEN")],
            lambda s, e: lay_tiktok(s, e, lay_advertisers()),
        )

    @task
    def extract_google(run_cfg: dict) -> dict:
        from marketing.extract_gg import lay_accounts, lay_google

        return _run_extract(
            run_cfg,
            "google",
            [("GOOGLE_DEVELOPER_TOKEN", "GOOGLE_DEV_TOKEN"), ("GOOGLE_ACCESS_TOKEN", "GOOGLE_TOKEN", "GOOGLE_REFRESH_TOKEN")],
            lambda s, e: lay_google(s, e, lay_accounts()),
        )

    @task
    def transform_ads_data(run_cfg: dict, meta_res: dict, tiktok_res: dict, google_res: dict) -> dict:
        from marketing.transform import run_transform

        logger.info(
            "=== TRANSFORM ADS (meta=%s, tiktok=%s, google=%s) ===",
            meta_res.get("rows", "skip"), tiktok_res.get("rows", "skip"), google_res.get("rows", "skip"),
        )
        return run_transform(
            raw_dir=RAW_DIR,
            out_dir=TRANSFORM_DIR,
            start_date=run_cfg["start_date"],
            end_date=run_cfg["end_date"],
        )

    @task
    def load_ads_to_redshift(transform_res: dict) -> dict:
        if transform_res.get("rows", 0) == 0:
            return {"loaded_rows": 0, "skipped": True}
        reload_env()
        require_any_env(
            [("S3_BUCKET_NAME",), ("AWS_ACCESS_KEY_ID", "REDSHIFT_IAM_ROLE_ARN"),
             ("AWS_DEFAULT_REGION",), ("REDSHIFT_HOST",), ("REDSHIFT_DB",),
             ("REDSHIFT_USER",), ("REDSHIFT_PASS",)],
            "load_ads_to_redshift",
        )
        from marketing.Load import load_to_s3_and_redshift

        return {**load_to_s3_and_redshift(src_path=transform_res["output_path"], raw_dir=RAW_DIR), "skipped": False}

    @task(outlets=[ADS_SILVER_ASSET])
    def validate_ads_silver(load_res: dict) -> dict:
        if load_res.get("skipped") or load_res.get("loaded_rows", 0) == 0:
            # Raise Skip để Airflow không phát ADS_SILVER_ASSET khi chưa có dữ liệu mới
            raise AirflowSkipException("Bỏ qua DQ và không phát Asset vì không có dữ liệu ads mới nạp.")
        reload_env()
        from marketing.Load import validate_ads

        return validate_ads(load_res)

    run_cfg = resolve_date_range()
    transformed = transform_ads_data(run_cfg, extract_meta(run_cfg), extract_tiktok(run_cfg), extract_google(run_cfg))
    validate_ads_silver(load_ads_to_redshift(transformed))