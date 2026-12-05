import os
from pathlib import Path
from psycopg2 import pool
from psycopg2.extras import RealDictCursor
from dotenv import load_dotenv

env_path = Path(__file__).resolve().parent.parent / ".env"
if env_path.exists():
    load_dotenv(dotenv_path=env_path)

redshift_pool = None


def get_pool():
    global redshift_pool
    if redshift_pool is None:
        redshift_pool = pool.SimpleConnectionPool(
            minconn=1,
            maxconn=10,
            host=os.getenv("REDSHIFT_HOST"),
            port=int(os.getenv("REDSHIFT_PORT", 5439)),
            dbname=os.getenv("REDSHIFT_DB", "dev"),
            user=os.getenv("REDSHIFT_API_USER") or os.getenv("REDSHIFT_USER"),
            password=os.getenv("REDSHIFT_API_PASSWORD") or os.getenv("REDSHIFT_PASSWORD"),
            sslmode="require",
        )
    return redshift_pool


def query_redshift(sql: str, params: tuple = None):
    db_pool = get_pool()
    conn = db_pool.getconn()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, params)
            return cur.fetchall()
    except Exception:
        conn.rollback()
        raise
    finally:
        db_pool.putconn(conn)