import glob
import logging
import os
import re

import boto3
import redshift_connector
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DEFAULT_SQL_DIR = os.path.join(BASE_DIR, "dags", "sql")
FLAT_SQL_FILENAME = "silver-behavior-flat-event.sql"
BRONZE_DDL = """
CREATE SCHEMA IF NOT EXISTS spectrum_db;
CREATE TABLE IF NOT EXISTS spectrum_db.bronze_events (
    event_date VARCHAR(20), event_timestamp BIGINT, event_name VARCHAR(512),
    event_params SUPER, event_previous_timestamp BIGINT, event_value_in_usd DOUBLE PRECISION,
    event_bundle_sequence_id BIGINT, event_server_timestamp_offset BIGINT,
    user_id VARCHAR(512), user_pseudo_id VARCHAR(512), privacy_info SUPER,
    user_properties SUPER, user_first_touch_timestamp BIGINT, user_ltv SUPER,
    device SUPER, geo SUPER, app_info SUPER, traffic_source SUPER,
    stream_id VARCHAR(512), platform VARCHAR(64), event_dimensions SUPER,
    ecommerce SUPER, items SUPER, collected_traffic_source SUPER,
    is_active_user BOOLEAN, batch_event_index BIGINT, batch_page_id BIGINT,
    batch_ordering_id BIGINT, session_traffic_source_last_click SUPER,
    publisher SUPER, event_original_occurrence_timestamp BIGINT
) DISTKEY(user_pseudo_id) SORTKEY(event_date);
"""


def reload_env() -> None:
    """Nạp lại .env với override=True để Celery worker luôn nhận biến mới nhất."""
    for p in (os.path.join(BASE_DIR, ".env"), "/opt/airflow/.env"):
        if os.path.exists(p):
            load_dotenv(p, override=True)


def _validate_run_date(run_date: str) -> str:
    val = str(run_date).strip()
    if not re.fullmatch(r"\d{8}", val):
        raise ValueError(f"run_date không hợp lệ (cần YYYYMMDD): {run_date!r}")
    return val


def connect_redshift():
    if not os.environ.get("REDSHIFT_HOST"):
        raise ValueError("Thiếu REDSHIFT_HOST (cần REDSHIFT_HOST, REDSHIFT_USER, REDSHIFT_PASS, REDSHIFT_DB).")
    return redshift_connector.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.environ.get("REDSHIFT_PORT", 5439)),
        database=os.environ.get("REDSHIFT_DB", "dev"),
        user=os.environ["REDSHIFT_USER"],
        password=os.environ["REDSHIFT_PASS"],
    )


def _copy_auth_clause() -> str:
    use_iam = os.environ.get("REDSHIFT_AUTH_MODE", "").lower() == "iam_role"
    iam, ak, sk = os.environ.get("REDSHIFT_IAM_ROLE_ARN"), os.environ.get("AWS_ACCESS_KEY_ID"), os.environ.get("AWS_SECRET_ACCESS_KEY")
    if (use_iam and iam) or (iam and not (ak and sk)):
        return f"IAM_ROLE '{iam}'"
    if ak and sk:
        return f"ACCESS_KEY_ID '{ak}' SECRET_ACCESS_KEY '{sk}'"
    raise ValueError("Thiếu AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY hoặc REDSHIFT_IAM_ROLE_ARN.")


def _exec_batch(cursor, sql_text: str) -> None:
    for cmd in sql_text.split(";"):
        if cmd.strip():
            cursor.execute(cmd)


def _table_exists(cursor, schema: str, table: str) -> bool:
    cursor.execute(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = %s AND table_name = %s LIMIT 1",
        (schema, table),
    )
    return cursor.fetchone() is not None


def _atomic_ctas_swap(cursor, schema: str, table: str, select_sql: str) -> None:
    """Dựng bảng qua staging (DISTKEY/SORTKEY) -> SWAP -> khôi phục GRANT SELECT."""
    staging = f"{schema}.{table}__staging"
    cursor.execute(f"DROP TABLE IF EXISTS {staging}")
    cursor.execute(f"CREATE TABLE {staging} DISTKEY(user_pseudo_id) SORTKEY(event_date) AS {select_sql}")
    cursor.execute(f"DROP TABLE IF EXISTS {schema}.{table}")
    cursor.execute(f"ALTER TABLE {staging} RENAME TO {table}")
    for env_key, default in (("REDSHIFT_BI_USER", "superset_user"), ("REDSHIFT_API_USER", "")):
        user = os.environ.get(env_key, default).strip()
        if user:
            cursor.execute("SELECT 1 FROM pg_user WHERE usename = %s LIMIT 1", (user,))
            if cursor.fetchone():
                cursor.execute(f'GRANT SELECT ON TABLE {schema}.{table} TO "{user}"')


def sync_bronze_events_from_s3(conn, run_date: str, full_refresh: bool = False) -> None:
    """Đồng bộ Parquet mới nhất từ S3 Bronze vào spectrum_db.bronze_events."""
    run_date = _validate_run_date(run_date)
    bucket = os.environ.get("S3_BUCKET_NAME", "candycrush-raw")
    prefix = os.environ.get("S3_PREFIX", "bronze-behavior/").rstrip("/") + "/"
    table_prefix = os.environ.get("SRC_TABLE_ID", "events_intraday_")
    region = os.environ.get("AWS_DEFAULT_REGION", "ap-southeast-2")

    cursor = conn.cursor()
    _exec_batch(cursor, BRONZE_DDL)
    cursor.execute("SELECT DISTINCT event_date FROM spectrum_db.bronze_events")
    existing_dates = {str(r[0]) for r in cursor.fetchall()}

    scan_prefix = f"{prefix}{table_prefix}" if (full_refresh or not existing_dates) else f"{prefix}{table_prefix}{run_date}"
    s3 = boto3.client("s3", aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"], aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"], region_name=region)

    latest_by_date: dict[str, tuple[tuple[int, object], str]] = {}
    pattern = re.compile(rf"{re.escape(table_prefix)}(\d{{8}})(?:_(\d+))?\.parquet$")
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=scan_prefix):
        for obj in page.get("Contents", []):
            m = pattern.search(os.path.basename(obj["Key"]))
            if m:
                rank = (int(m.group(2) or 0), obj["LastModified"])
                if m.group(1) not in latest_by_date or rank > latest_by_date[m.group(1)][0]:
                    latest_by_date[m.group(1)] = (rank, obj["Key"])

    dates_to_load = sorted(d for d in latest_by_date if d not in existing_dates or d == run_date)
    if not dates_to_load:
        logger.info("spectrum_db.bronze_events đã có dữ liệu mới nhất.")
        return

    auth_clause = _copy_auth_clause()
    for dt_str in dates_to_load:
        if dt_str in existing_dates:
            cursor.execute("DELETE FROM spectrum_db.bronze_events WHERE event_date = %s", (dt_str,))
        cursor.execute(f"COPY spectrum_db.bronze_events FROM 's3://{bucket}/{latest_by_date[dt_str][1]}' {auth_clause} REGION '{region}' FORMAT AS PARQUET SERIALIZETOJSON")
    conn.commit()


def _apply_silver_sql(
    cursor, schema: str, table: str, sql_path: str, run_date: str,
    full_refresh: bool, select_regex: str, date_filter_regex: str,
) -> int:
    """Helper dùng chung cho cả flat_events và 10 bảng silver.* (Incremental hoặc Atomic Swap)."""
    with open(sql_path, "r", encoding="utf-8") as f:
        raw_sql = f.read()
    if not raw_sql.strip():
        return 0

    if not _table_exists(cursor, schema, table) or full_refresh:
        match = re.search(select_regex, raw_sql, flags=re.IGNORECASE | re.DOTALL)
        if not match:
            raise ValueError(f"Không trích xuất được SELECT trong {sql_path}")
        select_all = re.sub(date_filter_regex, "", match.group(1), flags=re.IGNORECASE | re.MULTILINE)
        _atomic_ctas_swap(cursor, schema, table, select_all)
    else:
        _exec_batch(cursor, raw_sql.replace("{{ run_date }}", run_date).replace("{{run_date}}", run_date))

    cursor.execute(f"SELECT COUNT(*) FROM {schema}.{table} WHERE event_date = TO_DATE(%s, 'YYYYMMDD')", (run_date,))
    return int(cursor.fetchone()[0])


def load_all_to_redshift_silver(run_date: str, sql_dir: str = DEFAULT_SQL_DIR, full_refresh: bool = False) -> dict:
    """Chạy toàn bộ luồng Silver: Bronze S3 -> flat_events -> 10 bảng event SQL."""
    run_date = _validate_run_date(run_date)
    reload_env()
    conn = connect_redshift()
    try:
        sync_bronze_events_from_s3(conn, run_date, full_refresh=full_refresh)
        cur = conn.cursor()

        if not full_refresh:
            cur.execute("SELECT COUNT(*) FROM spectrum_db.bronze_events WHERE event_date = %s", (run_date,))
            if int(cur.fetchone()[0]) == 0:
                raise ValueError(f"Không có dữ liệu Bronze cho ngày {run_date}, hủy cập nhật Silver.")

        flat_rows = _apply_silver_sql(
            cur, "public", "flat_events", os.path.join(sql_dir, FLAT_SQL_FILENAME), run_date, full_refresh,
            r"CREATE\s+TEMP\s+TABLE\s+stg_flat_events\s+AS\s+(SELECT\b.*?GROUP\s+BY\b.*?);",
            r"^\s*WHERE\s+e\.event_date\s*=\s*'\{\{\s*run_date\s*\}\}'\s*$",
        )
        cur.execute("CREATE SCHEMA IF NOT EXISTS silver")
        event_counts = {}
        for path in sorted(p for p in glob.glob(os.path.join(sql_dir, "*.sql")) if os.path.basename(p) != FLAT_SQL_FILENAME):
            tbl = os.path.splitext(os.path.basename(path))[0]
            event_counts[f"silver.{tbl}"] = _apply_silver_sql(
                cur, "silver", tbl, path, run_date, full_refresh,
                r"INSERT\s+INTO\s+\S+\s+(SELECT\b.*?);",
                r"\s+AND\s+event_date\s*=\s*TO_DATE\('\{\{\s*run_date\s*\}\}'\s*,\s*'YYYYMMDD'\)",
            )
        conn.commit()
        return {"run_date": run_date, "flat_rows": flat_rows, "event_counts": event_counts}
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def validate_silver(silver_result: dict) -> dict:
    """Kiểm tra Data Quality & đối soát Bronze vs Silver cho ngày chạy."""
    reload_env()
    run_date = _validate_run_date(silver_result["run_date"])
    conn = connect_redshift()
    try:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM spectrum_db.bronze_events WHERE event_date = %s", (run_date,))
        bronze_rows = int(cur.fetchone()[0])

        cur.execute(
            """
            SELECT COUNT(*),
                   SUM(CASE WHEN event_name IS NULL OR event_date IS NULL OR event_timestamp IS NULL OR user_pseudo_id IS NULL THEN 1 ELSE 0 END)
            FROM public.flat_events WHERE event_date = TO_DATE(%s, 'YYYYMMDD')
            """,
            (run_date,),
        )
        flat_rows, null_key_rows = (int(x or 0) for x in cur.fetchone())

        if flat_rows == 0:
            raise ValueError(f"DQ FAIL: public.flat_events có 0 dòng ngày {run_date}.")
        if null_key_rows > 0:
            raise ValueError(f"DQ FAIL: có {null_key_rows} dòng thiếu khóa chính ngày {run_date}.")
        if bronze_rows > 0:
            if flat_rows > bronze_rows:
                raise ValueError(f"DQ FAIL: flat_events ({flat_rows}) > Bronze ({bronze_rows}) — nghi nhân bản JOIN!")
            if flat_rows < bronze_rows * 0.90:
                raise ValueError(f"DQ FAIL: flat_events ({flat_rows}) hụt >10% so với Bronze ({bronze_rows}).")
            if flat_rows != bronze_rows:
                logger.info("Dedup GROUP BY ngày %s: Bronze=%d -> flat_events=%d.", run_date, bronze_rows, flat_rows)

        event_counts = silver_result.get("event_counts", {})
        if sum(event_counts.values()) == 0:
            raise ValueError(f"DQ FAIL: toàn bộ 10 bảng silver.* đều 0 dòng ngày {run_date}.")

        return {"run_date": run_date, "bronze_rows": bronze_rows, "silver_flat_rows": flat_rows, "null_key_rows": null_key_rows, "event_counts": event_counts}
    finally:
        conn.close()