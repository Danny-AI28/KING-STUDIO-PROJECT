import argparse
import logging
import os
from typing import Iterable

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

# Đường dẫn gốc dự án: .../big-project-2 (hoặc /opt/airflow trong Docker)
BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DEFAULT_RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
DEFAULT_OUT_DIR = os.path.join(BASE_DIR, "data", "transform")
OUT_FILENAME = "fact_ad_country_daily.parquet"
QUARANTINE_FILENAME = "quarantine_fact_ad_country_daily.parquet"

PLATFORMS = ("meta", "tiktok", "google")

# Thứ tự cột đầu vào bắt buộc từ tầng raw
RAW_COLS = [
    "report_date", "platform", "account_id", "account_name", "account_currency",
    "campaign_id", "campaign_name", "adset_id", "adset_name", "ad_id", "ad_name",
    "country_code", "spend", "impressions", "clicks", "installs", "purchases",
    "purchase_value", "extracted_at",
]

# Thứ tự cột đầu ra phải KHỚP DDL của bảng Redshift ads.fact_ad_country_daily (COPY PARQUET map theo vị trí)
COLS = RAW_COLS + ["spend_usd", "purchase_value_usd"]

# Tỷ giá quy đổi sang USD (mở rộng qua FX_RATES_JSON trong .env nếu cần)
FX_TO_USD = {
    "USD": 1.0,
    "VND": 1.0 / 25400.0,
    "EUR": 1.08,
    "GBP": 1.27,
    "JPY": 1.0 / 154.0,
    "SGD": 0.74,
    "KRW": 1.0 / 1380.0,
    "THB": 1.0 / 34.5,
    "IDR": 1.0 / 15800.0,
    "MYR": 0.225,
    "PHP": 1.0 / 58.5,
    "TWD": 1.0 / 32.5,
    "AUD": 0.65,
    "CAD": 0.72,
    "BRL": 0.17,
}

ID_COLS = ["account_id", "campaign_id", "adset_id", "ad_id"]
STR_COLS = [
    "platform", "account_id", "account_name", "account_currency",
    "campaign_id", "campaign_name", "adset_id", "adset_name",
    "ad_id", "ad_name", "country_code",
]
NON_NULL_INT_COLS = ["impressions", "clicks"]
NULLABLE_INT_COLS = ["installs", "purchases"]       # NULL = nền tảng không trả, khác với 0
INT_COLS = NON_NULL_INT_COLS + NULLABLE_INT_COLS
RAW_MONEY_COLS = ["spend", "purchase_value"]
MONEY_COLS = ["spend", "purchase_value", "spend_usd", "purchase_value_usd"]
KEY_COLS = ["report_date", "platform", "ad_id", "country_code"]
REQUIRED_NON_NULL_COLS = KEY_COLS + ["account_id", "campaign_id", "adset_id", "account_currency"]
MAX_BAD_RATIO = 0.01                                # quá 1% dòng clicks > impressions thì fail

# Giới hạn độ dài VARCHAR khớp DDL trong dags/marketing/sql/table.sql
VARCHAR_LIMITS = {
    "platform": 10,
    "account_id": 40,
    "account_name": 256,
    "account_currency": 8,
    "campaign_id": 40,
    "campaign_name": 512,
    "adset_id": 40,
    "adset_name": 512,
    "ad_id": 40,
    "ad_name": 512,
    "country_code": 8,
}

# Schema PyArrow cố định để Redshift COPY FORMAT AS PARQUET luôn khớp kiểu (kể cả khi cột toàn NULL hoặc bảng rỗng)
ARROW_SCHEMA = pa.schema([
    ("report_date", pa.date32()),
    ("platform", pa.string()),
    ("account_id", pa.string()),
    ("account_name", pa.string()),
    ("account_currency", pa.string()),
    ("campaign_id", pa.string()),
    ("campaign_name", pa.string()),
    ("adset_id", pa.string()),
    ("adset_name", pa.string()),
    ("ad_id", pa.string()),
    ("ad_name", pa.string()),
    ("country_code", pa.string()),
    ("spend", pa.float64()),
    ("impressions", pa.int64()),
    ("clicks", pa.int64()),
    ("installs", pa.int64()),
    ("purchases", pa.int64()),
    ("purchase_value", pa.float64()),
    ("extracted_at", pa.timestamp("us")),
    ("spend_usd", pa.float64()),
    ("purchase_value_usd", pa.float64()),
])


def _clean_string_series(series: pd.Series, strip_decimal_zero: bool = False) -> pd.Series:
    """Chuẩn hóa cột về Pandas nullable string, giữ nguyên NULL (không biến NaN thành 'nan')."""
    if pd.api.types.is_float_dtype(series) and strip_decimal_zero:
        non_na = series.dropna()
        if not non_na.empty and (non_na % 1 == 0).all():
            series = series.astype("Int64")

    s = series.astype("string").str.strip()
    if strip_decimal_zero:
        s = s.str.replace(r"\.0+$", "", regex=True)
    return s.replace({"": pd.NA, "nan": pd.NA, "None": pd.NA, "NULL": pd.NA})


def _write_parquet_atomic(df: pd.DataFrame, out_path: str) -> None:
    """Ghi Parquet an toàn với schema PyArrow cố định và ghi qua file tạm rồi replace."""
    out_dir = os.path.dirname(out_path)
    os.makedirs(out_dir, exist_ok=True)
    tmp_path = f"{out_path}.tmp"

    if df.empty:
        table = pa.Table.from_arrays(
            [pa.array([], type=field.type) for field in ARROW_SCHEMA],
            schema=ARROW_SCHEMA,
        )
    else:
        table = pa.Table.from_pandas(df[COLS], schema=ARROW_SCHEMA, preserve_index=False)

    try:
        pq.write_table(table, tmp_path, compression="snappy")
        os.replace(tmp_path, out_path)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise


def read_raw(platform: str, raw_dir: str = DEFAULT_RAW_DIR) -> pd.DataFrame | None:
    """Đọc file parquet thô của một nền tảng và chuẩn hóa tên cột trước khi gộp."""
    path = os.path.join(raw_dir, f"{platform}.parquet")
    if not os.path.exists(path):
        raise FileNotFoundError(f"Thiếu {path}, chạy extract của {platform} trước")

    df = pd.read_parquet(path)
    if df.empty:
        logger.warning("File raw của %s rỗng (0 dòng): %s", platform, path)
        return None

    df = df.copy()

    # Chuẩn hóa cột platform nếu thiếu hoặc bị NULL
    if "platform" not in df.columns:
        df["platform"] = platform
    else:
        df["platform"] = df["platform"].fillna(platform)

    # Thống nhất cột thời gian trích xuất (ingested_at -> extracted_at)
    if "ingested_at" in df.columns:
        if "extracted_at" in df.columns:
            df["extracted_at"] = df["extracted_at"].fillna(df["ingested_at"])
            df = df.drop(columns="ingested_at")
        else:
            df = df.rename(columns={"ingested_at": "extracted_at"})
    elif "extracted_at" not in df.columns:
        logger.warning("File raw %s thiếu extracted_at/ingested_at, dùng giờ UTC hiện tại.", platform)
        df["extracted_at"] = pd.Timestamp.now(tz="UTC")

    # Chuẩn hóa tên cột legacy từ Meta nếu có (spend_usd / purchase_value_usd)
    used_usd_alias = False
    if "spend" not in df.columns and "spend_usd" in df.columns:
        df = df.rename(columns={"spend_usd": "spend"})
        used_usd_alias = True
    if "purchase_value" not in df.columns and "purchase_value_usd" in df.columns:
        df = df.rename(columns={"purchase_value_usd": "purchase_value"})
        used_usd_alias = True
    if "account_currency" not in df.columns and used_usd_alias:
        df["account_currency"] = "USD"

    missing = [c for c in RAW_COLS if c not in df.columns]
    if missing:
        raise ValueError(f"File raw của '{platform}' ({path}) thiếu cột: {missing}")

    return df[RAW_COLS]


def run_transform(
    raw_dir: str = DEFAULT_RAW_DIR,
    out_dir: str = DEFAULT_OUT_DIR,
    platforms: Iterable[str] = PLATFORMS,
    max_bad_ratio: float = MAX_BAD_RATIO,
) -> dict:
    """
    Gộp, chuẩn hóa kiểu dữ liệu, khử trùng và kiểm tra chất lượng dữ liệu quảng cáo
    từ tầng raw trước khi đẩy lên S3 / Redshift.
    """
    out_path = os.path.join(out_dir, OUT_FILENAME)
    quarantine_path = os.path.join(out_dir, QUARANTINE_FILENAME)

    frames = [df for p in platforms if (df := read_raw(p, raw_dir=raw_dir)) is not None]
    if not frames:
        logger.warning("Tất cả file raw đều rỗng (0 dòng). Ghi file parquet rỗng đúng schema.")
        empty_df = pd.DataFrame(columns=COLS)
        _write_parquet_atomic(empty_df, out_path)
        return {"output_path": out_path, "rows": 0, "quarantined_rows": 0, "platforms": {}}

    df = pd.concat(frames, ignore_index=True).copy()

    # 1) Chuẩn hóa chuỗi & kiểm tra NULL TRƯỚC khi ép kiểu
    for col in STR_COLS:
        df[col] = _clean_string_series(df[col], strip_decimal_zero=(col in ID_COLS))

    df["country_code"] = df["country_code"].fillna("UNKNOWN").str.upper()
    df["account_currency"] = df["account_currency"].str.upper()
    df["platform"] = df["platform"].str.lower()
    # Bỏ tiền tố 'act_' nếu account_id từ Meta còn dính prefix
    df["account_id"] = df["account_id"].str.replace(r"^act_", "", regex=True)

    null_errors = {
        col: int(df[col].isna().sum())
        for col in REQUIRED_NON_NULL_COLS
        if df[col].isna().any()
    }
    if null_errors:
        raise ValueError(f"Phát hiện giá trị NULL/rỗng ở các cột bắt buộc: {null_errors}")

    # 2) Ép kiểu dữ liệu khớp DDL Redshift
    df["report_date"] = pd.to_datetime(df["report_date"], errors="raise").dt.date

    for col in NON_NULL_INT_COLS:
        df[col] = pd.to_numeric(df[col], errors="raise").fillna(0).round().astype("int64")

    for col in NULLABLE_INT_COLS:
        df[col] = pd.to_numeric(df[col], errors="raise").round().astype("Int64")

    for col in RAW_MONEY_COLS:
        df[col] = pd.to_numeric(df[col], errors="raise").fillna(0.0).astype("float64")

    # Quy đổi sang USD làm tròn 2 chữ số thập phân
    unknown_ccy = set(df["account_currency"].dropna().unique()) - set(FX_TO_USD)
    if unknown_ccy:
        raise ValueError(f"Chưa có tỷ giá quy đổi USD cho loại tiền: {sorted(unknown_ccy)}")
    fx_rate = df["account_currency"].map(FX_TO_USD).astype("float64")
    df["spend_usd"] = (df["spend"] * fx_rate).round(2).astype("float64")
    df["purchase_value_usd"] = (df["purchase_value"] * fx_rate).round(2).astype("float64")

    df["extracted_at"] = (
        pd.to_datetime(df["extracted_at"], utc=True, errors="raise")
        .dt.tz_localize(None)
        .astype("datetime64[us]")
    )

    # Bảo vệ độ dài VARCHAR theo DDL Redshift (tránh lỗi COPY truncate)
    for col, max_len in VARCHAR_LIMITS.items():
        too_long = df[col].str.len() > max_len
        if too_long.fillna(False).any():
            n_long = int(too_long.sum())
            logger.warning(
                "Cột %s có %d dòng vượt quá VARCHAR(%d), tự động cắt gọn.",
                col, n_long, max_len,
            )
            df[col] = df[col].str.slice(0, max_len)

    # 3) Khử trùng (giữ bản mới nhất theo extracted_at)
    before_dedup = len(df)
    df = (
        df.sort_values("extracted_at", kind="mergesort", na_position="first")
        .drop_duplicates(KEY_COLS, keep="last")
        .reset_index(drop=True)
    )
    dedup_removed = before_dedup - len(df)
    if dedup_removed > 0:
        logger.info("Đã khử trùng %d dòng trùng khóa %s.", dedup_removed, KEY_COLS)

    if df.duplicated(KEY_COLS).any():
        raise ValueError("Vẫn còn dòng trùng khóa sau bước khử trùng.")

    # 4) Kiểm tra chất lượng dữ liệu (không dùng assert để tránh bị bỏ qua khi chạy python -O)
    neg_int_cols = [col for col in INT_COLS if (df[col].dropna() < 0).any()]
    if neg_int_cols:
        raise ValueError(f"Phát hiện giá trị âm ở cột số lượng: {neg_int_cols}")

    neg_money_cols = [col for col in MONEY_COLS if (df[col] < 0).any()]
    if neg_money_cols:
        raise ValueError(f"Phát hiện giá trị tiền âm ở cột: {neg_money_cols}")

    bad = df["clicks"] > df["impressions"]
    bad_count = int(bad.sum())
    ratio = float(bad.mean()) if len(df) else 0.0
    if bad_count > 0:
        logger.warning(
            "CẢNH BÁO: %d dòng có clicks > impressions (%.2f%%), đưa vào quarantine: %s",
            bad_count, ratio * 100, quarantine_path,
        )
        _write_parquet_atomic(df.loc[bad, COLS], quarantine_path)
        if ratio > max_bad_ratio:
            raise ValueError(
                f"Tỷ lệ dòng lỗi clicks > impressions vượt ngưỡng {max_bad_ratio:.0%}: "
                f"{bad_count}/{len(df)} ({ratio:.2%})"
            )
        df = df.loc[~bad].reset_index(drop=True)

    # 5) Ghi file an toàn với schema chuẩn Redshift
    _write_parquet_atomic(df, out_path)

    summary_df = df.groupby("platform")[INT_COLS + ["spend_usd", "purchase_value_usd"]].sum()
    summary_df.loc["TONG"] = summary_df.sum()
    logger.info("Đã ghi %d dòng vào %s\n%s", len(df), out_path, summary_df.to_string())

    return {
        "output_path": out_path,
        "rows": len(df),
        "start_date": str(df["report_date"].min()),
        "end_date": str(df["report_date"].max()),
        "total_spend_usd": round(float(df["spend_usd"].sum()), 2),
        "total_purchase_value_usd": round(float(df["purchase_value_usd"].sum()), 2),
        "dedup_removed": dedup_removed,
        "quarantined_rows": bad_count,
        "platforms": {
            str(p): int(cnt) for p, cnt in df["platform"].value_counts().items()
        },
    }


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    parser = argparse.ArgumentParser(description="Transform raw marketing ads parquet files.")
    parser.add_argument("--raw-dir", default=DEFAULT_RAW_DIR, help="Thư mục chứa raw parquet")
    parser.add_argument("--out-dir", default=DEFAULT_OUT_DIR, help="Thư mục xuất file đã transform")
    args = parser.parse_args()
    run_transform(raw_dir=args.raw_dir, out_dir=args.out_dir)


if __name__ == "__main__":
    main()
