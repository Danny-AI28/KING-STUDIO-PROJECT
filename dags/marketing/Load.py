import logging
import os
import tempfile

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import redshift_connector
from dotenv import load_dotenv

from marketing.transform import ARROW_SCHEMA, COLS

logger = logging.getLogger(__name__)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DEFAULT_SQL_DIR = os.path.join(BASE_DIR, "dags", "marketing", "sql")
DEFAULT_RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
ROOT = "ads/fact_ad_country_daily/"
BRONZE_ROOT = "bronze-ads/"
TABLE = "ads.fact_ad_country_daily"
SRC = os.path.join(BASE_DIR, "data", "transform", "fact_ad_country_daily.parquet")


def _reload_env() -> None:
    for env_path in (os.path.join(BASE_DIR, ".env"), "/opt/airflow/.env", ".env"):
        if os.path.exists(env_path):
            load_dotenv(env_path, override=True)


def _connect_redshift():
    return redshift_connector.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.environ.get("REDSHIFT_PORT", 5439)),
        database=os.environ.get("REDSHIFT_DB", "dev"),
        user=os.environ["REDSHIFT_USER"],
        password=os.environ["REDSHIFT_PASS"],
    )


def _copy_auth_clause() -> str:
    """Ưu tiên dùng AWS Access Key nếu có trong .env (tương thích sandbox khóa IAM Role)."""
    use_iam = os.environ.get("REDSHIFT_AUTH_MODE", "").lower() == "iam_role"
    ak = os.environ.get("AWS_ACCESS_KEY_ID")
    sk = os.environ.get("AWS_SECRET_ACCESS_KEY")
    iam_role = os.environ.get("REDSHIFT_IAM_ROLE_ARN")

    if not use_iam and ak and sk:
        return f"ACCESS_KEY_ID '{ak}' SECRET_ACCESS_KEY '{sk}'"
    if iam_role:
        return f"IAM_ROLE '{iam_role}'"
    raise ValueError("Thiếu AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY hoặc REDSHIFT_IAM_ROLE_ARN.")


def _execute_sql_batch(cursor, sql_text: str) -> None:
    for stmt in sql_text.split(";"):
        if stmt.strip():
            cursor.execute(stmt)


def _ensure_tables(conn, sql_dir: str) -> None:
    """Tạo schema/bảng nếu chưa có và tự nâng cấp thêm cột spend_usd/purchase_value_usd nếu thiếu."""
    cur = conn.cursor()
    with open(os.path.join(sql_dir, "table.sql"), "r", encoding="utf-8") as f:
        _execute_sql_batch(cur, f.read())

    cur.execute("""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = 'ads' AND table_name = 'fact_ad_country_daily'
    """)
    existing_cols = {r[0] for r in cur.fetchall()}

    added_usd = False
    for col in ("spend_usd", "purchase_value_usd"):
        if col not in existing_cols:
            cur.execute(f"ALTER TABLE {TABLE} ADD COLUMN {col} DOUBLE PRECISION")
            added_usd = True

    if added_usd:
        cur.execute(f"""
            UPDATE {TABLE}
            SET spend_usd = ROUND(spend, 2),
                purchase_value_usd = ROUND(purchase_value, 2)
            WHERE spend_usd IS NULL OR purchase_value_usd IS NULL
        """)
    conn.commit()


def _upload_df_parquet_s3(s3_client, df: pd.DataFrame, bucket: str, key: str) -> None:
    table = pa.Table.from_pandas(df[COLS], schema=ARROW_SCHEMA, preserve_index=False)
    with tempfile.NamedTemporaryFile(suffix=".parquet") as tmp:
        pq.write_table(table, tmp.name, compression="snappy")
        s3_client.upload_file(tmp.name, bucket, key)


def _archive_raw_to_s3(s3_client, bucket: str, raw_dir: str, end_date: str) -> None:
    """Lưu thêm bản raw từng nền tảng lên S3 Bronze để bảo toàn dấu vết nguồn."""
    if not os.path.isdir(raw_dir):
        return
    for p in ("meta", "tiktok", "google"):
        path = os.path.join(raw_dir, f"{p}.parquet")
        if os.path.exists(path):
            key = f"{BRONZE_ROOT}platform={p}/end_date={end_date}/data.parquet"
            s3_client.upload_file(path, bucket, key)


def load_to_s3_and_redshift(
    src_path: str = SRC,
    raw_dir: str = DEFAULT_RAW_DIR,
    sql_dir: str = DEFAULT_SQL_DIR,
) -> dict:
    _reload_env()
    bucket = os.environ["S3_BUCKET_NAME"]
    region = os.environ.get("AWS_DEFAULT_REGION", "ap-southeast-2")
    auth_clause = _copy_auth_clause()

    df = pd.read_parquet(src_path)
    if df.empty:
        logger.info("File %s rỗng (0 dòng). Bỏ qua nạp S3 & Redshift.", src_path)
        return {"loaded_rows": 0}

    start_date = str(df["report_date"].min())
    end_date = str(df["report_date"].max())
    expected_spend_usd = round(float(df["spend_usd"].sum()), 2)

    s3 = boto3.client(
        "s3",
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
        region_name=region,
    )
    _archive_raw_to_s3(s3, bucket, raw_dir, end_date)

    partitions = []
    for (p, d), g in df.groupby(["platform", "report_date"]):
        s3_key = f"{ROOT}platform={p}/report_date={d}/data.parquet"
        _upload_df_parquet_s3(s3, g, bucket, s3_key)
        partitions.append((str(p), str(d)))

    conn = _connect_redshift()
    try:
        _ensure_tables(conn, sql_dir)
        cur = conn.cursor()

        # Staging + Upsert (MERGE pattern trên Redshift)
        cur.execute(f"CREATE TEMP TABLE stg_fact_ad_country_daily (LIKE {TABLE})")
        for p, d in partitions:
            cur.execute(f"""
                COPY stg_fact_ad_country_daily
                FROM 's3://{bucket}/{ROOT}platform={p}/report_date={d}/'
                {auth_clause} REGION '{region}' FORMAT AS PARQUET
            """)

        cur.execute(f"""
            DELETE FROM {TABLE}
            USING (SELECT DISTINCT platform, report_date FROM stg_fact_ad_country_daily) s
            WHERE {TABLE}.platform = s.platform
              AND {TABLE}.report_date = s.report_date
        """)
        cur.execute(f"INSERT INTO {TABLE} SELECT * FROM stg_fact_ad_country_daily")

        # Cập nhật 2 bảng rollup cấp Adset và Campaign cho cùng khoảng ngày
        with open(os.path.join(sql_dir, "rollups.sql"), "r", encoding="utf-8") as f:
            rollup_sql = (
                f.read()
                .replace("{{ start_date }}", start_date)
                .replace("{{ end_date }}", end_date)
            )
        _execute_sql_batch(cur, rollup_sql)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    logger.info("%s: nạp staging + rollup thành công %d dòng (%s -> %s)", TABLE, len(df), start_date, end_date)
    return {
        "loaded_rows": len(df),
        "start_date": start_date,
        "end_date": end_date,
        "expected_spend_usd": expected_spend_usd,
        "partitions": len(partitions),
    }


def validate_ads(load_res: dict) -> dict:
    """Data Quality check trên Redshift cho ads.fact_ad_country_daily và 2 bảng rollup."""
    _reload_env()
    start_date = load_res["start_date"]
    end_date = load_res["end_date"]
    expected_spend = float(load_res["expected_spend_usd"])

    conn = _connect_redshift()
    try:
        cur = conn.cursor()
        cur.execute(
            f"""
            SELECT
                COUNT(*),
                COUNT(DISTINCT platform),
                ROUND(COALESCE(SUM(spend_usd), 0), 2),
                SUM(CASE WHEN spend_usd < 0 OR impressions < 0 OR clicks < 0 THEN 1 ELSE 0 END)
            FROM {TABLE}
            WHERE report_date BETWEEN %s AND %s
            """,
            (start_date, end_date),
        )
        rows, n_platforms, actual_spend, neg_rows = cur.fetchone()
        rows = int(rows or 0)
        n_platforms = int(n_platforms or 0)
        actual_spend = float(actual_spend or 0.0)
        neg_rows = int(neg_rows or 0)

        cur.execute(
            f"""
            SELECT COUNT(*) FROM (
                SELECT report_date, platform, ad_id, country_code
                FROM {TABLE}
                WHERE report_date BETWEEN %s AND %s
                GROUP BY 1, 2, 3, 4
                HAVING COUNT(*) > 1
            )
            """,
            (start_date, end_date),
        )
        dup_keys = int(cur.fetchone()[0])

        cur.execute(
            "SELECT COUNT(*) FROM ads.fact_adset_daily WHERE report_date BETWEEN %s AND %s",
            (start_date, end_date),
        )
        adset_rows = int(cur.fetchone()[0])

        cur.execute(
            "SELECT COUNT(*) FROM ads.fact_campaign_daily WHERE report_date BETWEEN %s AND %s",
            (start_date, end_date),
        )
        campaign_rows = int(cur.fetchone()[0])

        if rows == 0:
            raise ValueError(f"DQ FAIL: {TABLE} có 0 dòng trong khoảng {start_date}..{end_date}.")
        if n_platforms < 3:
            raise ValueError(f"DQ FAIL: chỉ có {n_platforms}/3 nền tảng trong khoảng {start_date}..{end_date}.")
        if neg_rows > 0:
            raise ValueError(f"DQ FAIL: có {neg_rows} dòng chỉ số âm.")
        if dup_keys > 0:
            raise ValueError(f"DQ FAIL: có {dup_keys} khóa trùng lặp trong {TABLE}.")
        if abs(actual_spend - expected_spend) > 0.05:
            raise ValueError(
                f"DQ FAIL: lệch tổng spend_usd Redshift ({actual_spend:.2f}) vs Transform ({expected_spend:.2f})."
            )
        if adset_rows == 0 or campaign_rows == 0:
            raise ValueError("DQ FAIL: bảng rollup fact_adset_daily hoặc fact_campaign_daily bị rỗng.")

        summary = {
            "start_date": start_date,
            "end_date": end_date,
            "fact_ad_rows": rows,
            "fact_adset_rows": adset_rows,
            "fact_campaign_rows": campaign_rows,
            "platforms": n_platforms,
            "total_spend_usd": actual_spend,
        }
        logger.info("Ads Data Quality PASS: %s", summary)
        return summary
    finally:
        conn.close()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s - %(message)s")
    res = load_to_s3_and_redshift()
    if res.get("loaded_rows", 0) > 0:
        validate_ads(res)


if __name__ == "__main__":
    main()
