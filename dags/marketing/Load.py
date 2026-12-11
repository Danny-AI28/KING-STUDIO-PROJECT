import logging
import os
import re
import tempfile
import uuid

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import redshift_connector
from dotenv import load_dotenv

from marketing.transform import ARROW_SCHEMA, COLS

logger = logging.getLogger(__name__)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DEFAULT_RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
DEFAULT_SQL_DIR = os.path.join(BASE_DIR, "dags", "marketing", "sql")
SRC = os.path.join(BASE_DIR, "data", "transform", "fact_ad_country_daily.parquet")

ROOT = "ads/fact_ad_country_daily/"
BRONZE_ROOT = "bronze-ads/"
STAGING_ROOT = "ads/_staging/"
TABLE = "ads.fact_ad_country_daily"
PLATFORMS = ("meta", "tiktok", "google")


def _reload_env() -> None:
    """Nạp lại .env để Celery worker luôn nhận cấu hình mới nhất."""
    for candidate in (os.path.join(BASE_DIR, ".env"), "/opt/airflow/.env"):
        if os.path.exists(candidate):
            load_dotenv(candidate, override=True)


def _validate_iso_date(value: str) -> str:
    """Đảm bảo ngày có dạng YYYY-MM-DD trước khi đưa vào SQL."""
    val = str(value).strip()
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", val):
        raise ValueError(f"Ngày không hợp lệ (cần YYYY-MM-DD): {value!r}")
    return val


def _connect_redshift():
    host = os.environ.get("REDSHIFT_HOST")
    if not host:
        raise ValueError("Chưa cấu hình REDSHIFT_HOST trong .env.")
    return redshift_connector.connect(
        host=host,
        port=int(os.environ.get("REDSHIFT_PORT", 5439)),
        database=os.environ.get("REDSHIFT_DB", "dev"),
        user=os.environ["REDSHIFT_USER"],
        password=os.environ["REDSHIFT_PASS"],
    )


def _copy_auth_clause() -> str:
    """Ưu tiên IAM Role (an toàn hơn); chỉ dùng Access Key khi cần thiết."""
    auth_mode = os.environ.get("REDSHIFT_AUTH_MODE", "").lower()
    iam_role = os.environ.get("REDSHIFT_IAM_ROLE_ARN")
    ak = os.environ.get("AWS_ACCESS_KEY_ID")
    sk = os.environ.get("AWS_SECRET_ACCESS_KEY")

    if auth_mode != "access_key" and iam_role:
        return f"IAM_ROLE '{iam_role}'"
    if ak and sk:
        return f"ACCESS_KEY_ID '{ak}' SECRET_ACCESS_KEY '{sk}'"
    if iam_role:
        return f"IAM_ROLE '{iam_role}'"
    raise ValueError("Thiếu REDSHIFT_IAM_ROLE_ARN hoặc AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY.")


def _execute_sql_batch(cursor, sql_text: str) -> None:
    for cmd in sql_text.split(";"):
        if cmd.strip():
            cursor.execute(cmd)


def _ensure_tables(conn, sql_dir: str) -> None:
    """Tạo schema ads và 3 bảng fact/rollup nếu chưa có."""
    with open(os.path.join(sql_dir, "table.sql"), "r", encoding="utf-8") as f:
        table_sql = f.read()
    cur = conn.cursor()
    _execute_sql_batch(cur, table_sql)
    conn.commit()


def _upload_df_parquet_s3(s3_client, df: pd.DataFrame, bucket: str, key: str) -> None:
    """Ghi DataFrame ra Parquet tạm, đóng file hoàn toàn rồi mới upload lên S3."""
    table = pa.Table.from_pandas(df[COLS], schema=ARROW_SCHEMA, preserve_index=False)
    fd, tmp_path = tempfile.mkstemp(suffix=".parquet")
    os.close(fd)
    try:
        pq.write_table(table, tmp_path, compression="snappy")
        s3_client.upload_file(tmp_path, bucket, key)
    finally:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)


def _archive_raw_to_s3(s3_client, bucket: str, raw_dir: str, end_date: str) -> list[str]:
    """Lưu trữ 3 file raw Parquet gốc lên tầng S3 Bronze để audit/replay."""
    uploaded: list[str] = []
    for platform in PLATFORMS:
        raw_path = os.path.join(raw_dir, f"{platform}.parquet")
        if not os.path.exists(raw_path):
            continue
        key = f"{BRONZE_ROOT}platform={platform}/end_date={end_date}/data.parquet"
        s3_client.upload_file(raw_path, bucket, key)
        uploaded.append(f"s3://{bucket}/{key}")
    return uploaded


def load_to_s3_and_redshift(
    src_path: str = SRC,
    raw_dir: str = DEFAULT_RAW_DIR,
    sql_dir: str = DEFAULT_SQL_DIR,
) -> dict:
    """Upload S3 (Bronze + partitioned Silver) và upsert vào Redshift bằng 1 lệnh COPY."""
    _reload_env()
    if not os.path.exists(src_path):
        raise FileNotFoundError(f"Không tìm thấy file transform: {src_path}")

    df = pd.read_parquet(src_path)
    if df.empty:
        logger.warning("File %s có 0 dòng, bỏ qua bước Load.", src_path)
        return {
            "loaded_rows": 0,
            "partitions": 0,
            "start_date": None,
            "end_date": None,
            "expected_spend_usd": 0.0,
            "expected_platforms": [],
        }

    df["report_date"] = pd.to_datetime(df["report_date"]).dt.strftime("%Y-%m-%d")
    start_date = _validate_iso_date(df["report_date"].min())
    end_date = _validate_iso_date(df["report_date"].max())
    expected_spend_usd = round(float(df["spend_usd"].sum()), 2)
    expected_platforms = sorted(df["platform"].astype(str).unique().tolist())

    region = os.environ.get("AWS_DEFAULT_REGION", "ap-southeast-2")
    bucket = os.environ.get("S3_BUCKET_NAME", "candycrush-raw")
    s3_client = boto3.client(
        "s3",
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        region_name=region,
    )

    # 1. Archive raw + upload partitioned Parquet cho Data Lake trên S3
    archived_keys = _archive_raw_to_s3(s3_client, bucket, raw_dir, end_date)
    partition_count = 0
    for (platform, report_date), part_df in df.groupby(["platform", "report_date"]):
        part_key = f"{ROOT}platform={platform}/report_date={report_date}/data.parquet"
        _upload_df_parquet_s3(s3_client, part_df, bucket, part_key)
        partition_count += 1

    # 2. Upload 1 file staging duy nhất để Redshift COPY 1 lần thay vì N lần
    staging_key = f"{STAGING_ROOT}{uuid.uuid4().hex}/data.parquet"
    _upload_df_parquet_s3(s3_client, df, bucket, staging_key)

    conn = _connect_redshift()
    try:
        _ensure_tables(conn, sql_dir)
        auth_clause = _copy_auth_clause()
        cur = conn.cursor()

        cur.execute(f"CREATE TEMP TABLE stg_fact_ad_country_daily (LIKE {TABLE})")
        cur.execute(f"""
            COPY stg_fact_ad_country_daily
            FROM 's3://{bucket}/{staging_key}'
            {auth_clause}
            REGION '{region}'
            FORMAT AS PARQUET
        """)

        cur.execute(f"""
            DELETE FROM {TABLE}
            USING (SELECT DISTINCT platform, report_date FROM stg_fact_ad_country_daily) s
            WHERE {TABLE}.platform = s.platform
              AND {TABLE}.report_date = s.report_date
        """)
        cur.execute(f"INSERT INTO {TABLE} SELECT * FROM stg_fact_ad_country_daily")

        with open(os.path.join(sql_dir, "rollups.sql"), "r", encoding="utf-8") as f:
            rollup_sql = f.read()
        rollup_sql = (
            rollup_sql.replace("{{ start_date }}", start_date)
            .replace("{{start_date}}", start_date)
            .replace("{{ end_date }}", end_date)
            .replace("{{end_date}}", end_date)
        )
        _execute_sql_batch(cur, rollup_sql)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
        try:
            s3_client.delete_object(Bucket=bucket, Key=staging_key)
        except Exception as cleanup_err:
            logger.warning("Không thể xóa file staging s3://%s/%s: %s", bucket, staging_key, cleanup_err)

    logger.info(
        "Đã nạp %d dòng (%d partitions, %s..%s) vào %s và chạy rollups.",
        len(df), partition_count, start_date, end_date, TABLE,
    )
    return {
        "loaded_rows": len(df),
        "partitions": partition_count,
        "archived_bronze": len(archived_keys),
        "start_date": start_date,
        "end_date": end_date,
        "expected_spend_usd": expected_spend_usd,
        "expected_platforms": expected_platforms,
    }


def validate_ads(load_res: dict) -> dict:
    """Kiểm tra Data Quality trên Redshift sau khi nạp Marketing Ads."""
    _reload_env()
    if int(load_res.get("loaded_rows", 0)) == 0:
        raise ValueError("Data Quality FAIL: loaded_rows = 0, không có dữ liệu để đối soát.")

    start_date = _validate_iso_date(load_res["start_date"])
    end_date = _validate_iso_date(load_res["end_date"])
    expected_spend = float(load_res.get("expected_spend_usd", 0.0))

    conn = _connect_redshift()
    try:
        cur = conn.cursor()
        cur.execute(
            f"""
            SELECT
                COUNT(*),
                COUNT(DISTINCT platform),
                SUM(CASE WHEN spend_usd < 0 OR impressions < 0 OR clicks < 0 OR installs < 0 THEN 1 ELSE 0 END),
                COALESCE(ROUND(SUM(spend_usd), 2), 0)
            FROM {TABLE}
            WHERE report_date BETWEEN %s AND %s
            """,
            (start_date, end_date),
        )
        rows, n_platforms, neg_rows, actual_spend = cur.fetchone()
        rows = int(rows or 0)
        n_platforms = int(n_platforms or 0)
        neg_rows = int(neg_rows or 0)
        actual_spend = float(actual_spend or 0.0)

        cur.execute(
            f"""
            SELECT COUNT(*) FROM (
                SELECT 1
                FROM {TABLE}
                WHERE report_date BETWEEN %s AND %s
                GROUP BY platform, account_id, campaign_id, adset_id, ad_id, country, report_date
                HAVING COUNT(*) > 1
            ) dup
            """,
            (start_date, end_date),
        )
        dup_keys = int(cur.fetchone()[0] or 0)

        cur.execute(
            "SELECT COUNT(*) FROM ads.fact_adset_daily WHERE report_date BETWEEN %s AND %s",
            (start_date, end_date),
        )
        adset_rows = int(cur.fetchone()[0] or 0)

        cur.execute(
            "SELECT COUNT(*) FROM ads.fact_campaign_daily WHERE report_date BETWEEN %s AND %s",
            (start_date, end_date),
        )
        campaign_rows = int(cur.fetchone()[0] or 0)

        if rows == 0:
            raise ValueError(f"Data Quality FAIL: {TABLE} có 0 dòng trong {start_date}..{end_date}.")
        if n_platforms < 3:
            raise ValueError(f"Data Quality FAIL: chỉ có {n_platforms}/3 platform trong {start_date}..{end_date}.")
        if neg_rows > 0:
            raise ValueError(f"Data Quality FAIL: phát hiện {neg_rows} dòng có metric âm.")
        if dup_keys > 0:
            raise ValueError(f"Data Quality FAIL: phát hiện {dup_keys} khóa chính bị trùng.")
        if abs(actual_spend - expected_spend) > 0.05:
            raise ValueError(
                f"Data Quality FAIL: lệch spend_usd Redshift ({actual_spend}) vs Parquet ({expected_spend})."
            )
        if adset_rows == 0 or campaign_rows == 0:
            raise ValueError(
                f"Data Quality FAIL: bảng rollup rỗng (adset={adset_rows}, campaign={campaign_rows})."
            )

        return {
            "start_date": start_date,
            "end_date": end_date,
            "fact_rows": rows,
            "platforms": n_platforms,
            "actual_spend_usd": actual_spend,
            "expected_spend_usd": expected_spend,
            "adset_rows": adset_rows,
            "campaign_rows": campaign_rows,
        }
    finally:
        conn.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    res = load_to_s3_and_redshift()
    print("Load result:", res)
    if res["loaded_rows"] > 0:
        print("DQ result:", validate_ads(res))