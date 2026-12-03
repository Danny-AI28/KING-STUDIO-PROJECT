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


def reload_env() -> None:
    """Nạp lại .env với override=True để Celery worker luôn nhận biến mới nhất."""
    for env_candidate in (os.path.join(BASE_DIR, ".env"), "/opt/airflow/.env"):
        if os.path.exists(env_candidate):
            load_dotenv(env_candidate, override=True)


def connect_redshift():
    host = os.environ.get("REDSHIFT_HOST")
    if not host:
        raise ValueError(
            "Chưa cấu hình biến môi trường REDSHIFT_HOST trong file .env! "
            "Vui lòng thêm: REDSHIFT_HOST, REDSHIFT_USER, REDSHIFT_PASS, REDSHIFT_DB."
        )
    return redshift_connector.connect(
        host=host,
        port=int(os.environ.get("REDSHIFT_PORT", 5439)),
        database=os.environ.get("REDSHIFT_DB", "dev"),
        user=os.environ.get("REDSHIFT_USER"),
        password=os.environ.get("REDSHIFT_PASS"),
    )


def _table_exists(cursor, schema: str, table: str) -> bool:
    cursor.execute(
        """
        SELECT 1 FROM information_schema.tables
        WHERE table_schema = %s AND table_name = %s
        LIMIT 1
        """,
        (schema, table),
    )
    return cursor.fetchone() is not None


def _execute_sql_batch(cursor, sql_text: str) -> None:
    for cmd in sql_text.split(";"):
        if cmd.strip():
            cursor.execute(cmd)


def sync_bronze_events_from_s3(conn, run_date: str) -> None:
    """Đảm bảo spectrum_db.bronze_events tồn tại và đồng bộ Parquet mới nhất từ S3 theo ngày."""
    bucket = os.environ.get("S3_BUCKET_NAME", "candycrush-raw")
    prefix = os.environ.get("S3_PREFIX", "bronze-behavior/").rstrip("/") + "/"
    region = os.environ.get("AWS_DEFAULT_REGION", "ap-southeast-2")
    ak = os.environ["AWS_ACCESS_KEY_ID"]
    sk = os.environ["AWS_SECRET_ACCESS_KEY"]

    cursor = conn.cursor()
    cursor.execute("CREATE SCHEMA IF NOT EXISTS spectrum_db")
    cursor.execute("""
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
        ) SORTKEY(event_date)
    """)

    s3 = boto3.client("s3", aws_access_key_id=ak, aws_secret_access_key=sk, region_name=region)
    latest_by_date = {}
    pattern = re.compile(r"events_intraday_(\d{8})(?:_(\d+))?\.parquet$")

    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            match = pattern.search(os.path.basename(obj["Key"]))
            if not match:
                continue
            dt_str = match.group(1)
            rank = (int(match.group(2) or 0), obj["LastModified"])
            if dt_str not in latest_by_date or rank > latest_by_date[dt_str][0]:
                latest_by_date[dt_str] = (rank, obj["Key"])

    if not latest_by_date:
        logger.warning("Không tìm thấy file Parquet GA4 nào tại s3://%s/%s", bucket, prefix)
        return

    cursor.execute("SELECT DISTINCT event_date FROM spectrum_db.bronze_events")
    existing_dates = {str(r[0]) for r in cursor.fetchall()}
    dates_to_load = sorted(d for d in latest_by_date if d not in existing_dates or d == run_date)

    if not dates_to_load:
        logger.info("spectrum_db.bronze_events đã có đủ dữ liệu mới nhất từ S3.")
        return

    logger.info("Đang đồng bộ %d ngày từ S3 vào spectrum_db.bronze_events...", len(dates_to_load))
    for dt_str in dates_to_load:
        _, s3_key = latest_by_date[dt_str]
        if dt_str in existing_dates:
            cursor.execute("DELETE FROM spectrum_db.bronze_events WHERE event_date = %s", (dt_str,))
        cursor.execute(f"""
            COPY spectrum_db.bronze_events
            FROM 's3://{bucket}/{s3_key}'
            ACCESS_KEY_ID '{ak}' SECRET_ACCESS_KEY '{sk}' REGION '{region}'
            FORMAT AS PARQUET SERIALIZETOJSON
        """)
    conn.commit()


def _load_flat_events(conn, sql_dir: str, run_date: str, full_refresh: bool) -> int:
    """Cập nhật public.flat_events từ silver-behavior-flat-event.sql (incremental hoặc full swap)."""
    sql_path = os.path.join(sql_dir, FLAT_SQL_FILENAME)
    with open(sql_path, "r", encoding="utf-8") as f:
        sql_query = f.read()

    cursor = conn.cursor()
    flat_exists = _table_exists(cursor, "public", "flat_events")

    if not flat_exists or full_refresh:
        logger.info("Dựng bảng public.flat_events toàn bộ lịch sử (atomic staging swap)...")
        match = re.search(
            r"CREATE\s+TEMP\s+TABLE\s+stg_flat_events\s+AS\s+(SELECT\b.*?GROUP\s+BY\b.*?);",
            sql_query,
            flags=re.IGNORECASE | re.DOTALL,
        )
        if not match:
            raise ValueError(f"Không trích xuất được câu SELECT từ {FLAT_SQL_FILENAME}")

        select_sql = re.sub(
            r"^\s*WHERE\s+e\.event_date\s*=\s*'\{\{\s*run_date\s*\}\}'\s*$",
            "",
            match.group(1),
            flags=re.IGNORECASE | re.MULTILINE,
        )
        cursor.execute("DROP TABLE IF EXISTS public.flat_events__staging")
        cursor.execute(f"CREATE TABLE public.flat_events__staging SORTKEY(event_date) AS {select_sql}")
        cursor.execute("DROP TABLE IF EXISTS public.flat_events")
        cursor.execute("ALTER TABLE public.flat_events__staging RENAME TO flat_events")
        conn.commit()
    else:
        cursor.execute("SELECT COUNT(*) FROM spectrum_db.bronze_events WHERE event_date = %s", (run_date,))
        if int(cursor.fetchone()[0]) == 0:
            raise ValueError(f"Không có dữ liệu Bronze cho ngày {run_date}, hủy cập nhật flat_events.")

        rendered = sql_query.replace("{{ run_date }}", run_date).replace("{{run_date}}", run_date)
        _execute_sql_batch(cursor, rendered)
        conn.commit()

    cursor.execute("SELECT COUNT(*) FROM public.flat_events WHERE event_date = TO_DATE(%s, 'YYYYMMDD')", (run_date,))
    return int(cursor.fetchone()[0])


def _sync_event_tables_from_sql(conn, sql_dir: str, run_date: str, full_refresh: bool) -> dict:
    """Kế thừa toàn bộ các file <event>.sql trong dags/sql/ để cập nhật 10 bảng silver.<event>."""
    cursor = conn.cursor()
    cursor.execute("CREATE SCHEMA IF NOT EXISTS silver")

    sql_files = sorted(
        p for p in glob.glob(os.path.join(sql_dir, "*.sql"))
        if os.path.basename(p) != FLAT_SQL_FILENAME
    )
    counts = {}

    for path in sql_files:
        table_name = os.path.splitext(os.path.basename(path))[0]
        with open(path, "r", encoding="utf-8") as f:
            raw_sql = f.read()
        if not raw_sql.strip():
            continue

        if not _table_exists(cursor, "silver", table_name) or full_refresh:
            match = re.search(r"INSERT\s+INTO\s+\S+\s+(SELECT\b.*?);", raw_sql, flags=re.IGNORECASE | re.DOTALL)
            if not match:
                raise ValueError(f"Không trích xuất được câu SELECT trong {path}")
            select_all = re.sub(
                r"\s+AND\s+event_date\s*=\s*TO_DATE\('\{\{\s*run_date\s*\}\}'\s*,\s*'YYYYMMDD'\)",
                "",
                match.group(1),
                flags=re.IGNORECASE,
            )
            staging = f"silver.{table_name}__staging"
            cursor.execute(f"DROP TABLE IF EXISTS {staging}")
            cursor.execute(f"CREATE TABLE {staging} SORTKEY(event_date) AS {select_all}")
            cursor.execute(f"DROP TABLE IF EXISTS silver.{table_name}")
            cursor.execute(f"ALTER TABLE {staging} RENAME TO {table_name}")
        else:
            rendered = raw_sql.replace("{{ run_date }}", run_date).replace("{{run_date}}", run_date)
            _execute_sql_batch(cursor, rendered)

        cursor.execute(
            f"SELECT COUNT(*) FROM silver.{table_name} WHERE event_date = TO_DATE(%s, 'YYYYMMDD')",
            (run_date,),
        )
        counts[f"silver.{table_name}"] = int(cursor.fetchone()[0])

    conn.commit()
    return counts


def load_all_to_redshift_silver(run_date: str, sql_dir: str = DEFAULT_SQL_DIR, full_refresh: bool = False) -> dict:
    """Chạy toàn bộ luồng Silver: đồng bộ Bronze S3 -> flat_events -> 10 bảng event SQL."""
    reload_env()
    conn = connect_redshift()
    try:
        sync_bronze_events_from_s3(conn, run_date)
        flat_rows = _load_flat_events(conn, sql_dir, run_date, full_refresh)
        event_counts = _sync_event_tables_from_sql(conn, sql_dir, run_date, full_refresh)
        return {"run_date": run_date, "flat_rows": flat_rows, "event_counts": event_counts}
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def validate_silver(silver_result: dict) -> dict:
    """Kiểm tra Data Quality & đối soát số dòng Bronze vs Silver cho ngày chạy."""
    reload_env()
    run_date = silver_result["run_date"]
    conn = connect_redshift()
    try:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM spectrum_db.bronze_events WHERE event_date = %s", (run_date,))
        bronze_rows = int(cur.fetchone()[0])

        cur.execute(
            """
            SELECT
                COUNT(*),
                SUM(CASE WHEN event_name IS NULL OR event_date IS NULL OR event_timestamp IS NULL OR user_pseudo_id IS NULL THEN 1 ELSE 0 END)
            FROM public.flat_events
            WHERE event_date = TO_DATE(%s, 'YYYYMMDD')
            """,
            (run_date,),
        )
        flat_rows, null_key_rows = cur.fetchone()
        flat_rows = int(flat_rows or 0)
        null_key_rows = int(null_key_rows or 0)

        if flat_rows == 0:
            raise ValueError(f"Data Quality FAIL: public.flat_events có 0 dòng cho ngày {run_date}.")
        if null_key_rows > 0:
            raise ValueError(f"Data Quality FAIL: có {null_key_rows} dòng thiếu khóa chính ngày {run_date}.")
        if flat_rows != bronze_rows:
            logger.warning("Chênh lệch dòng Bronze (%d) vs Silver flat_events (%d) ngày %s.", bronze_rows, flat_rows, run_date)

        return {
            "run_date": run_date,
            "bronze_rows": bronze_rows,
            "silver_flat_rows": flat_rows,
            "null_key_rows": null_key_rows,
            "event_counts": silver_result.get("event_counts", {}),
        }
    finally:
        conn.close()
