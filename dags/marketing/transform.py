import argparse
import json
import logging
import os
from typing import Iterable

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DEFAULT_RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
DEFAULT_OUT_DIR = os.path.join(BASE_DIR, "data", "transform")
OUT_FILENAME = "fact_ad_country_daily.parquet"
QUARANTINE_FILENAME = "quarantine_fact_ad_country_daily.parquet"
PLATFORMS = ("meta", "tiktok", "google")

RAW_COLS = [
    "report_date", "platform", "account_id", "account_name", "account_currency",
    "campaign_id", "campaign_name", "adset_id", "adset_name", "ad_id", "ad_name",
    "country_code", "spend", "impressions", "clicks", "installs", "purchases",
    "purchase_value", "extracted_at",
]
COLS = RAW_COLS + ["spend_usd", "purchase_value_usd"]

DEFAULT_FX_TO_USD = {
    "USD": 1.0, "VND": 1.0 / 25400.0, "EUR": 1.08, "GBP": 1.27, "JPY": 1.0 / 154.0,
    "SGD": 0.74, "KRW": 1.0 / 1380.0, "THB": 1.0 / 34.5, "IDR": 1.0 / 15800.0,
    "MYR": 0.225, "PHP": 1.0 / 58.5, "TWD": 1.0 / 32.5, "AUD": 0.65, "CAD": 0.72, "BRL": 0.17,
}

ID_COLS = ["account_id", "campaign_id", "adset_id", "ad_id"]
STR_COLS = [
    "platform", "account_id", "account_name", "account_currency",
    "campaign_id", "campaign_name", "adset_id", "adset_name", "ad_id", "ad_name", "country_code",
]
NON_NULL_INT_COLS = ["impressions", "clicks"]
NULLABLE_INT_COLS = ["installs", "purchases"]
INT_COLS = NON_NULL_INT_COLS + NULLABLE_INT_COLS
RAW_MONEY_COLS = ["spend", "purchase_value"]
MONEY_COLS = RAW_MONEY_COLS + ["spend_usd", "purchase_value_usd"]
KEY_COLS = ["report_date", "platform", "ad_id", "country_code"]
REQUIRED_NON_NULL_COLS = KEY_COLS + ["account_id", "campaign_id", "adset_id", "account_currency"]
MAX_BAD_RATIO = 0.01

VARCHAR_LIMITS = {
    "platform": 10, "account_id": 40, "account_name": 256, "account_currency": 8,
    "campaign_id": 40, "campaign_name": 512, "adset_id": 40, "adset_name": 512,
    "ad_id": 40, "ad_name": 512, "country_code": 8,
}

ARROW_SCHEMA = pa.schema([
    ("report_date", pa.date32()), ("platform", pa.string()), ("account_id", pa.string()),
    ("account_name", pa.string()), ("account_currency", pa.string()), ("campaign_id", pa.string()),
    ("campaign_name", pa.string()), ("adset_id", pa.string()), ("adset_name", pa.string()),
    ("ad_id", pa.string()), ("ad_name", pa.string()), ("country_code", pa.string()),
    ("spend", pa.float64()), ("impressions", pa.int64()), ("clicks", pa.int64()),
    ("installs", pa.int64()), ("purchases", pa.int64()), ("purchase_value", pa.float64()),
    ("extracted_at", pa.timestamp("us")), ("spend_usd", pa.float64()), ("purchase_value_usd", pa.float64()),
])


def _load_fx_rates() -> dict[str, float]:
    """Lấy bảng tỷ giá mặc định và cho phép ghi đè/bổ sung qua FX_RATES_JSON trong .env."""
    rates = dict(DEFAULT_FX_TO_USD)
    raw_json = os.environ.get("FX_RATES_JSON", "").strip()
    if raw_json:
        custom = json.loads(raw_json)
        rates.update({str(k).upper(): float(v) for k, v in custom.items()})
    return rates


def _clean_string_series(series: pd.Series, strip_decimal_zero: bool = False) -> pd.Series:
    """Chuẩn hóa về Pandas nullable string, giữ nguyên NULL (tránh NaN biến thành 'nan')."""
    if pd.api.types.is_float_dtype(series) and strip_decimal_zero:
        non_na = series.dropna()
        if not non_na.empty and (non_na % 1 == 0).all():
            series = series.astype("Int64")

    s = series.astype("string").str.strip()
    if strip_decimal_zero:
        s = s.str.replace(r"\.0+$", "", regex=True)
    return s.replace({"": pd.NA, "nan": pd.NA, "NaN": pd.NA, "None": pd.NA, "NULL": pd.NA, "<NA>": pd.NA})


def _write_parquet_atomic(df: pd.DataFrame, out_path: str) -> None:
    """Ghi Parquet an toàn theo schema cố định qua file .tmp -> os.replace."""
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    tmp_path = f"{out_path}.tmp"
    table = (
        pa.Table.from_arrays([pa.array([], type=f.type) for f in ARROW_SCHEMA], schema=ARROW_SCHEMA)
        if df.empty
        else pa.Table.from_pandas(df[COLS], schema=ARROW_SCHEMA, preserve_index=False)
    )
    try:
        pq.write_table(table, tmp_path, compression="snappy")
        os.replace(tmp_path, out_path)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise


def read_raw(platform: str, raw_dir: str = DEFAULT_RAW_DIR) -> pd.DataFrame | None:
    """Đọc 1 file parquet raw và chuẩn hóa tên cột về RAW_COLS."""
    path = os.path.join(raw_dir, f"{platform}.parquet")
    if not os.path.exists(path):
        raise FileNotFoundError(f"Thiếu {path}, chạy extract của {platform} trước")

    df = pd.read_parquet(path)
    if df.empty:
        logger.warning("File raw của %s rỗng (0 dòng): %s", platform, path)
        return None

    df = df.copy()
    df["platform"] = df["platform"].fillna(platform) if "platform" in df.columns else platform

    if "ingested_at" in df.columns:
        if "extracted_at" in df.columns:
            df["extracted_at"] = df["extracted_at"].fillna(df["ingested_at"])
            df = df.drop(columns="ingested_at")
        else:
            df = df.rename(columns={"ingested_at": "extracted_at"})
    elif "extracted_at" not in df.columns:
        logger.warning("File raw %s thiếu extracted_at/ingested_at, dùng UTC hiện tại.", platform)
        df["extracted_at"] = pd.Timestamp.now(tz="UTC")

    used_usd_alias = False
    if "spend" not in df.columns and "spend_usd" in df.columns:
        df, used_usd_alias = df.rename(columns={"spend_usd": "spend"}), True
    if "purchase_value" not in df.columns and "purchase_value_usd" in df.columns:
        df, used_usd_alias = df.rename(columns={"purchase_value_usd": "purchase_value"}), True
    if "account_currency" not in df.columns and used_usd_alias:
        df["account_currency"] = "USD"

    missing = [c for c in RAW_COLS if c not in df.columns]
    if missing:
        raise ValueError(f"File raw '{platform}' ({path}) thiếu cột: {missing}")
    return df[RAW_COLS]


def _normalize_and_cast(df: pd.DataFrame) -> pd.DataFrame:
    """Chuẩn hóa chuỗi, kiểm tra NULL bắt buộc, ép kiểu Redshift và quy đổi USD."""
    for col in STR_COLS:
        df[col] = _clean_string_series(df[col], strip_decimal_zero=(col in ID_COLS))

    df["country_code"] = df["country_code"].fillna("UNKNOWN").str.upper()
    df["account_currency"] = df["account_currency"].str.upper()
    df["platform"] = df["platform"].str.lower()
    df["account_id"] = df["account_id"].str.replace(r"^act_", "", regex=True)

    null_errors = {c: int(df[c].isna().sum()) for c in REQUIRED_NON_NULL_COLS if df[c].isna().any()}
    if null_errors:
        raise ValueError(f"Phát hiện giá trị NULL/rỗng ở các cột bắt buộc: {null_errors}")

    df["report_date"] = pd.to_datetime(df["report_date"], errors="raise").dt.date
    for col in NON_NULL_INT_COLS:
        df[col] = pd.to_numeric(df[col], errors="raise").fillna(0).round().astype("int64")
    for col in NULLABLE_INT_COLS:
        df[col] = pd.to_numeric(df[col], errors="raise").round().astype("Int64")
    for col in RAW_MONEY_COLS:
        df[col] = pd.to_numeric(df[col], errors="raise").fillna(0.0).astype("float64")

    fx_rates = _load_fx_rates()
    unknown_ccy = set(df["account_currency"].dropna().unique()) - set(fx_rates)
    if unknown_ccy:
        raise ValueError(f"Chưa có tỷ giá quy đổi USD cho loại tiền: {sorted(unknown_ccy)}")
    fx = df["account_currency"].map(fx_rates).astype("float64")
    df["spend_usd"] = (df["spend"] * fx).round(2).astype("float64")
    df["purchase_value_usd"] = (df["purchase_value"] * fx).round(2).astype("float64")
    df["extracted_at"] = (
        pd.to_datetime(df["extracted_at"], utc=True, errors="raise")
        .dt.tz_localize(None)
        .astype("datetime64[us]")
    )

    for col, max_len in VARCHAR_LIMITS.items():
        too_long = df[col].str.len() > max_len
        if too_long.fillna(False).any():
            logger.warning("Cột %s có %d dòng vượt VARCHAR(%d), tự cắt gọn.", col, int(too_long.sum()), max_len)
            df[col] = df[col].str.slice(0, max_len)
    return df


def _dedup_and_validate(df: pd.DataFrame, quarantine_path: str, max_bad_ratio: float) -> tuple[pd.DataFrame, int, int]:
    """Khử trùng theo khóa chính và tách dòng lỗi clicks > impressions vào quarantine."""
    before_dedup = len(df)
    df = (
        df.sort_values("extracted_at", kind="mergesort", na_position="first")
        .drop_duplicates(KEY_COLS, keep="last")
        .reset_index(drop=True)
    )
    dedup_removed = before_dedup - len(df)
    if dedup_removed > 0:
        logger.info("Đã khử trùng %d dòng trùng khóa %s.", dedup_removed, KEY_COLS)

    neg_ints = [c for c in INT_COLS if (df[c].dropna() < 0).any()]
    neg_money = [c for c in MONEY_COLS if (df[c] < 0).any()]
    if neg_ints or neg_money:
        raise ValueError(f"Phát hiện giá trị âm ở cột: {neg_ints + neg_money}")

    bad = df["clicks"] > df["impressions"]
    bad_count = int(bad.sum())
    if bad_count > 0:
        ratio = float(bad.mean())
        logger.warning("Phát hiện %d dòng clicks > impressions (%.2f%%) -> quarantine: %s", bad_count, ratio * 100, quarantine_path)
        _write_parquet_atomic(df.loc[bad, COLS], quarantine_path)
        if ratio > max_bad_ratio:
            raise ValueError(f"Tỷ lệ clicks > impressions vượt {max_bad_ratio:.0%}: {bad_count}/{len(df)} ({ratio:.2%})")
        df = df.loc[~bad].reset_index(drop=True)

    return df, dedup_removed, bad_count


def run_transform(
    raw_dir: str = DEFAULT_RAW_DIR,
    out_dir: str = DEFAULT_OUT_DIR,
    platforms: Iterable[str] = PLATFORMS,
    max_bad_ratio: float = MAX_BAD_RATIO,
    start_date: str | None = None,
    end_date: str | None = None,
) -> dict:
    """Hợp nhất raw ads -> chuẩn hóa -> khử trùng -> DQ -> xuất Parquet chuẩn Redshift."""
    out_path = os.path.join(out_dir, OUT_FILENAME)
    quarantine_path = os.path.join(out_dir, QUARANTINE_FILENAME)

    frames = [df for p in platforms if (df := read_raw(p, raw_dir=raw_dir)) is not None]
    if not frames:
        _write_parquet_atomic(pd.DataFrame(columns=COLS), out_path)
        return {"output_path": out_path, "rows": 0, "quarantined_rows": 0, "platforms": {}}

    df = _normalize_and_cast(pd.concat(frames, ignore_index=True).copy())
    if start_date and end_date:
        s_dt = pd.to_datetime(start_date).date()
        e_dt = pd.to_datetime(end_date).date()
        df = df.loc[(df["report_date"] >= s_dt) & (df["report_date"] <= e_dt)].reset_index(drop=True)

    df, dedup_removed, bad_count = _dedup_and_validate(df, quarantine_path, max_bad_ratio)
    _write_parquet_atomic(df, out_path)

    if df.empty:
        return {"output_path": out_path, "rows": 0, "dedup_removed": dedup_removed, "quarantined_rows": bad_count, "platforms": {}}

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
        "platforms": {str(p): int(c) for p, c in df["platform"].value_counts().items()},
    }


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s - %(message)s")
    parser = argparse.ArgumentParser(description="Transform raw marketing ads parquet files.")
    parser.add_argument("--raw-dir", default=DEFAULT_RAW_DIR)
    parser.add_argument("--out-dir", default=DEFAULT_OUT_DIR)
    args = parser.parse_args()
    run_transform(raw_dir=args.raw_dir, out_dir=args.out_dir)


if __name__ == "__main__":
    main()