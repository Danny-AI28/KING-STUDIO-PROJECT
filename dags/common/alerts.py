import logging
import os

import requests
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def _reload_env() -> None:
    for env_candidate in (os.path.join(BASE_DIR, ".env"), "/opt/airflow/.env"):
        if os.path.exists(env_candidate):
            load_dotenv(env_candidate, override=True)


def send_discord_alert(content: str) -> bool:
    """Gửi thông báo tới Discord webhook nếu DISCORD_WEBHOOK_URL đã cấu hình."""
    _reload_env()
    webhook = os.environ.get("DISCORD_WEBHOOK_URL")
    if not webhook:
        logger.info("Chưa cấu hình DISCORD_WEBHOOK_URL trong .env. Nội dung alert:\n%s", content)
        return False

    try:
        resp = requests.post(webhook, json={"content": content[:1900]}, timeout=15)
        resp.raise_for_status()
        logger.info("Đã gửi alert Discord thành công (HTTP %s).", resp.status_code)
        return True
    except Exception as e:
        logger.warning("Không gửi được alert Discord (%s): %s", e, content)
        return False


def on_failure_discord_alert(context: dict) -> None:
    """Airflow on_failure_callback dùng chung cho mọi DAG để bắn cảnh báo lỗi về Discord."""
    ti = context.get("task_instance")
    dag = context.get("dag")
    dag_id = getattr(dag, "dag_id", None) or getattr(ti, "dag_id", "unknown_dag")
    task_id = getattr(ti, "task_id", "unknown_task")
    run_id = context.get("run_id") or getattr(ti, "run_id", "")
    exc = str(context.get("exception") or "Unknown error")[:600]

    msg = (
        f"🚨 **[AIRFLOW ALERT] Task FAILED**\n"
        f"• **DAG:** `{dag_id}`\n"
        f"• **Task:** `{task_id}`\n"
        f"• **Run ID:** `{run_id}`\n"
        f"• **Lỗi:** ```{exc}```"
    )
    send_discord_alert(msg)
