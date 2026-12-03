import contextlib
import logging
import os
import sys
from datetime import date, timedelta

import pendulum
from airflow import DAG
from airflow.sdk import Asset, Param, task
from dotenv import load_dotenv

# Khai báo đường dẫn để Python tìm thấy package marketing/ trong dags/
DAGS_DIR = os.path.dirname(os.path.abspath(__file__))
if DAGS_DIR not in sys.path:
    sys.path.insert(0, DAGS_DIR)

from common.alerts import on_failure_discord_alert

BASE_DIR = os.path.dirname(DAGS_DIR)
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
TRANSFORM_DIR = os.path.join(BASE_DIR, "data", "transform")
TZ_VN = "Asia/Ho_Chi_Minh"
LOOKBACK_DAYS_DEFAULT = 3

# Asset phát ra sau khi Marketing Silver qua kiểm tra chất lượng -> kích hoạt DAG Gold
ADS_SILVER_ASSET = Asset("redshift://default-workgroup:5439/dev/ads/fact_ad_country_daily")

def _reload_env() -> None:
    """Nạp lại .env với override=True để Celery worker nhận biến mới ngay không cần restart."""
    for env_candidate in [os.path.join(BASE_DIR, ".env"), "/opt/airflow/.env"]:
        if os.path.exists(env_candidate):
            load_dotenv(env_candidate, override=True)


_reload_env()

logger = logging.getLogger(__name__)

default_args = {
    "owner": "duong",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "on_failure_callback": on_failure_discord_alert,
}


@contextlib.contextmanager
def _working_dir(path: str):
    """Đổi working directory tạm thời để các script dùng đường dẫn tương đối chạy đúng."""
    prev = os.getcwd()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(prev)


def _require_any_env(key_groups: list[tuple[str, ...]], stage_name: str) -> None:
    missing = [
        "/".join(group)
        for group in key_groups
        if not any(os.environ.get(k) for k in group)
    ]
    if missing:
        raise ValueError(
            f"Thiếu biến môi trường cho bước {stage_name}: {', '.join(missing)}. "
            "Vui lòng bổ sung vào file .env."
        )


def _save_raw_parquet(df, platform: str) -> tuple[str, int]:
    """Ghi DataFrame raw ra file parquet theo cơ chế atomic (.tmp -> replace)."""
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


# -------------------------------------------------------------------------
# KHAI BÁO AIRFLOW DAG (TASKFLOW API - AIRFLOW 3)
# -------------------------------------------------------------------------
with DAG(
    dag_id="ads_fact_daily",
    description="Meta/TikTok/Google ads -> transform -> S3 -> Redshift (lookback 3 ngày)",
    start_date=pendulum.datetime(2026, 11, 1, tz=TZ_VN),
    schedule="0 6 * * *",                               # 06:00 sáng giờ VN mỗi ngày
    catchup=False,                                      # backfill làm tay bằng param lookback_days
    max_active_runs=1,                                  # tránh ghi đè chéo lên cùng file raw/transform
    default_args=default_args,
    tags=["ads", "marketing", "etl", "s3", "redshift"],
    params={
        "end_date": Param(
            default=None,
            type=["null", "string"],
            title="Ngày kết thúc (YYYY-MM-DD)",
            description="Nhập dạng YYYY-MM-DD (vd: 2026-11-30). Để trống = lấy ngày chạy mặc định.",
        ),
        "lookback_days": Param(
            default=LOOKBACK_DAYS_DEFAULT,
            type="integer",
            minimum=1,
            maximum=90,
            title="Số ngày lookback",
            description="Số ngày lùi lại để cập nhật số liệu về muộn (mặc định 3 ngày).",
        ),
        "skip_extract": Param(
            default=False,
            type="boolean",
            title="Bỏ qua Extract",
            description="Bật nếu đã có sẵn file trong data/raw/*.parquet và chỉ muốn chạy Transform + Load.",
        ),
    },
) as dag:

    @task
    def resolve_date_range(params=None, **context) -> dict:
        """Tính khoảng ngày [start_date, end_date] dựa trên Trigger params hoặc lịch chạy."""
        params = params or {}
        lookback = int(params.get("lookback_days") or LOOKBACK_DAYS_DEFAULT)
        skip_extract = bool(params.get("skip_extract", False))

        raw_end = params.get("end_date")
        if raw_end and str(raw_end).strip():
            end_dt = date.fromisoformat(str(raw_end).strip())
        else:
            dag_run = context.get("dag_run")
            if dag_run and getattr(dag_run, "run_type", None) == "scheduled" and context.get("ds"):
                end_dt = date.fromisoformat(context["ds"])
            else:
                end_dt = (pendulum.now(TZ_VN) - timedelta(days=1)).date()

        start_dt = end_dt - timedelta(days=lookback - 1)
        cfg = {
            "start_date": start_dt.isoformat(),
            "end_date": end_dt.isoformat(),
            "lookback_days": lookback,
            "skip_extract": skip_extract,
        }
        logger.info("Cấu hình chạy marketing ETL: %s", cfg)
        return cfg

    @task
    def extract_meta(run_cfg: dict) -> dict:
        """Trích xuất dữ liệu quảng cáo Meta Ads -> data/raw/meta.parquet."""
        raw_path = os.path.join(RAW_DIR, "meta.parquet")
        if run_cfg.get("skip_extract") and os.path.exists(raw_path):
            logger.info("Bỏ qua extract Meta, dùng file sẵn có: %s", raw_path)
            return {"platform": "meta", "path": raw_path, "skipped": True}

        _reload_env()
        _require_any_env([("META_ACCESS_TOKEN", "META_TOKEN")], "extract_meta")
        start_dt = date.fromisoformat(run_cfg["start_date"])
        end_dt = date.fromisoformat(run_cfg["end_date"])
        logger.info("=== EXTRACT META (%s -> %s) ===", start_dt, end_dt)

        # Lazy import để tránh lỗi parse DAG khi chưa khai báo đủ token của từng nền tảng
        with _working_dir(BASE_DIR):
            from marketing.extect_meta import lay_meta
            df = lay_meta(start_dt, end_dt)

        path, n_rows = _save_raw_parquet(df, "meta")
        logger.info("Meta hoàn tất: %d dòng -> %s", n_rows, path)
        return {"platform": "meta", "path": path, "rows": n_rows, "skipped": False}

    @task
    def extract_tiktok(run_cfg: dict) -> dict:
        """Trích xuất dữ liệu quảng cáo TikTok Ads -> data/raw/tiktok.parquet."""
        raw_path = os.path.join(RAW_DIR, "tiktok.parquet")
        if run_cfg.get("skip_extract") and os.path.exists(raw_path):
            logger.info("Bỏ qua extract TikTok, dùng file sẵn có: %s", raw_path)
            return {"platform": "tiktok", "path": raw_path, "skipped": True}

        _reload_env()
        _require_any_env([("TIKTOK_ACCESS_TOKEN", "TIKTOK_TOKEN")], "extract_tiktok")
        start_dt = date.fromisoformat(run_cfg["start_date"])
        end_dt = date.fromisoformat(run_cfg["end_date"])
        logger.info("=== EXTRACT TIKTOK (%s -> %s) ===", start_dt, end_dt)

        with _working_dir(BASE_DIR):
            from marketing.extract_tiktok import lay_advertisers, lay_tiktok
            advertisers = lay_advertisers()
            df, failed = lay_tiktok(start_dt, end_dt, advertisers)

        if failed:
            logger.warning("Các advertiser TikTok bị lỗi: %s", failed)
            if df.empty:
                raise RuntimeError(f"Toàn bộ advertiser TikTok thất bại: {failed}")

        path, n_rows = _save_raw_parquet(df, "tiktok")
        logger.info("TikTok hoàn tất: %d dòng -> %s", n_rows, path)
        return {"platform": "tiktok", "path": path, "rows": n_rows, "failed": failed, "skipped": False}

    @task
    def extract_google(run_cfg: dict) -> dict:
        """Trích xuất dữ liệu quảng cáo Google Ads -> data/raw/google.parquet."""
        raw_path = os.path.join(RAW_DIR, "google.parquet")
        if run_cfg.get("skip_extract") and os.path.exists(raw_path):
            logger.info("Bỏ qua extract Google, dùng file sẵn có: %s", raw_path)
            return {"platform": "google", "path": raw_path, "skipped": True}

        _reload_env()
        _require_any_env(
            [
                ("GOOGLE_DEVELOPER_TOKEN", "GOOGLE_DEV_TOKEN"),
                ("GOOGLE_ACCESS_TOKEN", "GOOGLE_TOKEN", "GOOGLE_REFRESH_TOKEN"),
            ],
            "extract_google",
        )
        start_dt = date.fromisoformat(run_cfg["start_date"])
        end_dt = date.fromisoformat(run_cfg["end_date"])
        logger.info("=== EXTRACT GOOGLE (%s -> %s) ===", start_dt, end_dt)

        with _working_dir(BASE_DIR):
            from marketing.extract_gg import lay_accounts, lay_google
            accounts = lay_accounts()
            df, failed = lay_google(start_dt, end_dt, accounts)

        if failed:
            logger.warning("Các account Google bị lỗi: %s", failed)
            if df.empty:
                raise RuntimeError(f"Toàn bộ account Google thất bại: {failed}")

        path, n_rows = _save_raw_parquet(df, "google")
        logger.info("Google hoàn tất: %d dòng -> %s", n_rows, path)
        return {"platform": "google", "path": path, "rows": n_rows, "failed": failed, "skipped": False}

    @task
    def transform_ads_data(meta_res: dict, tiktok_res: dict, google_res: dict) -> dict:
        """Gộp, chuẩn hóa kiểu dữ liệu, khử trùng và kiểm tra chất lượng dữ liệu ads."""
        from marketing.transform import run_transform

        logger.info("=== TRANSFORM ADS DATA (meta=%s, tiktok=%s, google=%s) ===",
                    meta_res.get("rows", "skip"), tiktok_res.get("rows", "skip"), google_res.get("rows", "skip"))
        result = run_transform(raw_dir=RAW_DIR, out_dir=TRANSFORM_DIR)
        logger.info("Transform hoàn tất: %s", result)
        return result

    @task
    def load_ads_to_redshift(transform_res: dict) -> dict:
        """Đẩy dữ liệu đã transform lên S3 và nạp staging + rollup vào Redshift ads.*."""
        rows = transform_res.get("rows", 0)
        if rows == 0:
            logger.info("Không có dòng dữ liệu nào sau transform (0 dòng). Bỏ qua bước Load S3/Redshift.")
            return {"loaded_rows": 0, "skipped": True}

        _reload_env()
        _require_any_env(
            [
                ("S3_BUCKET_NAME",),
                ("AWS_ACCESS_KEY_ID", "REDSHIFT_IAM_ROLE_ARN"),
                ("AWS_DEFAULT_REGION",),
                ("REDSHIFT_HOST",),
                ("REDSHIFT_DB",),
                ("REDSHIFT_USER",),
                ("REDSHIFT_PASS",),
            ],
            "load_ads_to_redshift",
        )
        logger.info("=== LOAD S3 & REDSHIFT STAGING + ROLLUP (%d dòng) ===", rows)

        from marketing.Load import load_to_s3_and_redshift
        res = load_to_s3_and_redshift(
            src_path=transform_res["output_path"],
            raw_dir=RAW_DIR,
        )
        return {**res, "skipped": False}

    @task(outlets=[ADS_SILVER_ASSET])
    def validate_ads_silver(load_res: dict) -> dict:
        """Kiểm tra Data Quality & đối soát số liệu Ads trên Redshift."""
        if load_res.get("skipped") or load_res.get("loaded_rows", 0) == 0:
            logger.info("Bỏ qua kiểm tra chất lượng vì không có dữ liệu mới nạp.")
            return {"skipped": True}

        _reload_env()
        from marketing.Load import validate_ads
        return validate_ads(load_res)

    # -------------------------------------------------------------------------
    # LIÊN KẾT CÁC TASK: resolve -> [3 extracts song song] -> transform -> load -> DQ
    # -------------------------------------------------------------------------
    run_cfg = resolve_date_range()
    meta_out = extract_meta(run_cfg)
    tiktok_out = extract_tiktok(run_cfg)
    google_out = extract_google(run_cfg)
    transformed = transform_ads_data(meta_out, tiktok_out, google_out)
    loaded = load_ads_to_redshift(transformed)
    validate_ads_silver(loaded)
