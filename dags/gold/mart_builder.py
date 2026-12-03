import logging
import os

import pendulum
import redshift_connector
from dotenv import load_dotenv

from common.alerts import send_discord_alert

logger = logging.getLogger(__name__)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DEFAULT_SQL_DIR = os.path.join(BASE_DIR, "dags", "gold", "sql")
TZ_VN = "Asia/Ho_Chi_Minh"

GOLD_TABLES = (
    "gold.ua_roas_daily",
    "gold.user_daily",
    "gold.game_revenue_reconciliation_daily",
    "gold.cohort_roas_d7",
    "gold.cost_monitoring",
)


def reload_env() -> None:
    for env_candidate in (os.path.join(BASE_DIR, ".env"), "/opt/airflow/.env"):
        if os.path.exists(env_candidate):
            load_dotenv(env_candidate, override=True)


def connect_redshift():
    reload_env()
    host = os.environ.get("REDSHIFT_HOST")
    if not host:
        raise ValueError("Chưa cấu hình REDSHIFT_HOST trong .env.")
    return redshift_connector.connect(
        host=host,
        port=int(os.environ.get("REDSHIFT_PORT", 5439)),
        database=os.environ.get("REDSHIFT_DB", "dev"),
        user=os.environ.get("REDSHIFT_USER"),
        password=os.environ.get("REDSHIFT_PASS"),
    )


def resolve_silver_date_bounds() -> tuple[str, str]:
    """Lấy khoảng ngày hiện có từ Silver (mặc định dùng khi Gold chạy toàn bộ hoặc theo Asset)."""
    conn = connect_redshift()
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT
              LEAST(
                COALESCE((SELECT MIN(report_date) FROM ads.fact_ad_country_daily), CURRENT_DATE),
                COALESCE((SELECT MIN(event_date) FROM public.flat_events), CURRENT_DATE)
              )::VARCHAR,
              GREATEST(
                COALESCE((SELECT MAX(report_date) FROM ads.fact_ad_country_daily), CURRENT_DATE),
                COALESCE((SELECT MAX(event_date) FROM public.flat_events), CURRENT_DATE)
              )::VARCHAR
        """)
        start_d, end_d = cur.fetchone()
        return str(start_d), str(end_d)
    finally:
        conn.close()


def run_gold_sql(
    sql_filename: str,
    target_table: str,
    start_date: str | None = None,
    end_date: str | None = None,
    sql_dir: str = DEFAULT_SQL_DIR,
) -> dict:
    """Thực thi 1 file SQL dựng bảng Gold trên Redshift trong transaction an toàn."""
    sql_path = os.path.join(sql_dir, sql_filename)
    with open(sql_path, "r", encoding="utf-8") as f:
        sql_text = f.read()

    if start_date:
        sql_text = sql_text.replace("{{ start_date }}", start_date)
    if end_date:
        sql_text = sql_text.replace("{{ end_date }}", end_date)

    conn = connect_redshift()
    try:
        cur = conn.cursor()
        for stmt in sql_text.split(";"):
            if stmt.strip():
                cur.execute(stmt)
        conn.commit()

        cur.execute(f"SELECT COUNT(*) FROM {target_table}")
        total_rows = int(cur.fetchone()[0])
        logger.info("%s hoàn tất: tổng %d dòng", target_table, total_rows)
        return {"table": target_table, "total_rows": total_rows}
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def check_data_contract(start_date: str, end_date: str, enforce_sla: bool = False) -> dict:
    """Kiểm tra Data Contract tầng Gold (row counts, khóa, đối soát chi phí, SLA 08:30 VN)."""
    now_vn = pendulum.now(TZ_VN)
    sla_cutoff = now_vn.replace(hour=8, minute=30, second=0, microsecond=0)
    sla_met = now_vn <= sla_cutoff
    if not sla_met:
        msg = f"SLA 08:30 VN chưa đạt (thời điểm xong: {now_vn.format('YYYY-MM-DD HH:mm:ss')})"
        if enforce_sla:
            raise ValueError(f"Data Contract FAIL: {msg}")
        logger.warning(msg)

    conn = connect_redshift()
    try:
        cur = conn.cursor()
        table_counts = {}
        for tbl in GOLD_TABLES:
            cur.execute(f"SELECT COUNT(*) FROM {tbl}")
            cnt = int(cur.fetchone()[0])
            if cnt == 0:
                raise ValueError(f"Data Contract FAIL: bảng {tbl} bị rỗng (0 dòng).")
            table_counts[tbl] = cnt

        cur.execute(
            """
            SELECT ROUND(COALESCE(SUM(spend_usd), 0), 2)
            FROM ads.fact_ad_country_daily
            WHERE report_date BETWEEN %s AND %s
            """,
            (start_date, end_date),
        )
        silver_spend = float(cur.fetchone()[0])

        cur.execute(
            """
            SELECT
              ROUND(COALESCE(SUM(spend_usd), 0), 2),
              SUM(CASE WHEN spend_usd < 0 THEN 1 ELSE 0 END)
            FROM gold.ua_roas_daily
            WHERE report_date BETWEEN %s AND %s
            """,
            (start_date, end_date),
        )
        gold_spend, neg_spend = cur.fetchone()
        gold_spend = float(gold_spend or 0.0)
        if int(neg_spend or 0) > 0:
            raise ValueError(f"Data Contract FAIL: phát hiện {neg_spend} dòng spend_usd < 0 ở gold.ua_roas_daily.")
        if abs(gold_spend - silver_spend) > 0.05:
            raise ValueError(
                f"Data Contract FAIL: lệch tổng spend_usd Gold ({gold_spend:.2f}) vs Silver ({silver_spend:.2f})."
            )

        cur.execute("""
            SELECT COUNT(*) FROM gold.cost_monitoring
            WHERE anomaly_flag IN ('SPIKE', 'DROP')
              AND report_date = (SELECT MAX(report_date) FROM gold.cost_monitoring)
        """)
        anomalies = int(cur.fetchone()[0])

        cur.execute("""
            SELECT
              MAX(event_date)::VARCHAR,
              SUM(CASE WHEN event_date = (SELECT MAX(event_date) FROM gold.user_daily) THEN dau ELSE 0 END),
              ROUND(SUM(CASE WHEN event_date = (SELECT MAX(event_date) FROM gold.user_daily) THEN total_revenue_usd ELSE 0 END), 2)
            FROM gold.user_daily
        """)
        latest_beh_date, latest_dau, latest_rev = cur.fetchone()

        contract = {
            "start_date": start_date,
            "end_date": end_date,
            "sla_met_before_0830": sla_met,
            "table_counts": table_counts,
            "gold_spend_usd": gold_spend,
            "silver_spend_usd": silver_spend,
            "cost_anomalies_latest_day": anomalies,
            "latest_behavior_date": str(latest_beh_date),
            "latest_dau": int(latest_dau or 0),
            "latest_behavior_revenue_usd": float(latest_rev or 0.0),
        }
        logger.info("Gold Data Contract PASS: %s", contract)
        return contract
    finally:
        conn.close()
