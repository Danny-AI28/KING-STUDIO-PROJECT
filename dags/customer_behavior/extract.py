import logging
import os
import re

from google.cloud import bigquery
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

def _resolve_google_credentials() -> str:
    "định vị file sevice account (key.json) ở máy local hoặc airflow sever"
    current = os.environ.get("GOOGLE_APPLICATION_CREDENTIAL", "")
    if current and os.path.isabs(current) and os.path.exists(current):
        return current

    key_name = os.path.basename(current or "jde_behavior_key.json")
    base_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))) # giúp việc truy xuất chính xác vào gốc big-project-2
    candidate = [
        current,
        os.path.join(base_dir, key_name),
        os.path.join(base_dir, "config", key_name),
        os.path.join("/opt/airflow", key_name),
        os.path.join("/opt/airflow/config", key_name),
    ]

    for path in candidates:
        if path and os.path.exists(path):
            abs_path = os.path.abspath(path)
            os.environ["GOOGLE_APPLICATION_CREDENTIAL"] = abs_path
            return abs_path
    raise FileNotFoundError(f"Không tìm thấy file key trong:{candidates}")
def extract_all(out_dir: str, run_date: str, overwrite: bool = False) -> list[str]: #Nếu thấy file ngày trước thì có thể bỏ qua
    if not re.fullmatch(r"\d{8}", str(run_date)):
        raise ValueError(f"run_date không hợp lệ (cần YYYYMMDD): {run_date!r}")
    _resolve_google_credentials()
    src_project = os.environ["SRC_PROJECT_ID"]
    src_dataset= os.environ["SRC_DATASET_ID"]
    table_id = f"{os.environ.get('SRC_TABLE_ID', 'events_intraday_')}{run_date}"
    location = os.environ.get("SRC_BQ_LOCATION", "US")

    os.makedirs(out_dir, exist_ok=True)
    out_path = os.path.join(out_dir, f"{table_id}.parquet")
    if os.path.exists(out_path) and not overwrite:
        logger.info("Đã có trên đĩa, không cần extract", out_path)
        return[out_path]
    client = bigquery.Client(project =src_project)
    query_job = client.query(
        f"select * from `{src_project}.{src_dataset}.{table_id}`",
        location = location,
    )
    try:
        arrow_table = query_job.to.arrow(create_bqstorage_client = True)
    except Exception as e:
        logger.warning("Storage Read API không ok, chuyển qua Rest API", e)        
        arrow_table = query_job.to.arrow(create_bqstorage_client = False)

    if arrow_table.num_rows == 0:
        logger.info ("Bảng %s ko có giá trị.", table_id)
        return[]

    tmp_path = f"{out_path}.tmp"
    try:
        pq.write_table(arrow_table, tmp_path, compression = "SNAPPY")
        os.replace(tmp_path, out_path)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise
    logging.info("Đã lưu %s (%d dong) ->%s", table_id, arrow_table.num_rows, out_path)
    return [out_path]
