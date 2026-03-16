"""
Load processed transaction data into PostgreSQL dimensional model.

Usage:
    python scripts/load_dw.py

Environment:
    DB_URL=postgresql+psycopg2://postgres:postgres@localhost:5432/fintech_dw
"""

from pathlib import Path
import os
import pandas as pd
from sqlalchemy import create_engine, text


ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data"
PROCESSED_DIR = ROOT / "processed"
SUSPICIOUS_DIR = ROOT / "suspicious"
SCHEMA_SQL = ROOT / "sql" / "dw_schema.sql"

DB_URL = os.getenv(
    "DB_URL",
    "postgresql+psycopg2://postgres:postgres@localhost:5432/fintech_dw",
)


def _read_csvs(folder: Path) -> pd.DataFrame:
    files = sorted(folder.glob("*.csv"))
    if not files:
        return pd.DataFrame()
    frames = [pd.read_csv(file) for file in files]
    return pd.concat(frames, ignore_index=True)


def _load_schema(engine):
    schema_sql = SCHEMA_SQL.read_text(encoding="utf-8")
    with engine.begin() as conn:
        conn.execute(text(schema_sql))


def _build_dim_time(df_tx: pd.DataFrame) -> pd.DataFrame:
    ts = pd.to_datetime(df_tx["timestamp"], errors="coerce").dropna().drop_duplicates().sort_values()
    dim = pd.DataFrame({"ts": ts})
    if dim.empty:
        return dim
    dim["time_key"] = dim["ts"].dt.strftime("%Y%m%d%H%M%S").astype("int64")
    dim["dt"] = dim["ts"].dt.date
    dim["year"] = dim["ts"].dt.year
    dim["month"] = dim["ts"].dt.month
    dim["day"] = dim["ts"].dt.day
    dim["hour"] = dim["ts"].dt.hour
    dim["minute"] = dim["ts"].dt.minute
    dim["day_of_week"] = dim["ts"].dt.dayofweek
    dim["is_weekend"] = dim["day_of_week"] >= 5
    return dim[["time_key", "ts", "dt", "year", "month", "day", "hour", "minute", "day_of_week", "is_weekend"]]


def main():
    engine = create_engine(DB_URL)

    print(f"Using DB: {DB_URL}")
    _load_schema(engine)

    df_processed = _read_csvs(PROCESSED_DIR)
    df_suspicious = _read_csvs(SUSPICIOUS_DIR)

    if df_processed.empty and df_suspicious.empty:
        print("No files found in processed/ or suspicious/. Nothing to load.")
        return

    if not df_processed.empty:
        df_processed["is_suspicious"] = False
        if "suspicious_reason" not in df_processed.columns:
            df_processed["suspicious_reason"] = None

    if not df_suspicious.empty:
        df_suspicious["is_suspicious"] = True
        if "suspicious_reason" not in df_suspicious.columns:
            df_suspicious["suspicious_reason"] = "manual_flag"

    df_tx = pd.concat([df_processed, df_suspicious], ignore_index=True)
    df_tx = df_tx.drop_duplicates(subset=["transaction_id"], keep="last")

    users = pd.read_csv(DATA_DIR / "users.csv")[[
        "user_id",
        "country",
        "account_status",
        "kyc_level",
        "risk_score",
        "transaction_limit_daily",
    ]].drop_duplicates(subset=["user_id"])

    merchants = pd.read_csv(DATA_DIR / "companies.csv")[[
        "merchant_id",
        "company_name",
        "country",
        "category",
        "company_size",
        "merchant_status",
        "risk_score",
    ]].drop_duplicates(subset=["merchant_id"])

    dim_payment_methods = (
        pd.read_csv(DATA_DIR / "payment_methods.csv")[["payment_type", "provider"]]
        .rename(columns={"payment_type": "payment_method", "provider": "payment_provider"})
        .dropna()
        .drop_duplicates()
        .reset_index(drop=True)
    )

    # Also include combinations that may appear in transactions.
    tx_methods = df_tx[["payment_method", "payment_provider"]].dropna().drop_duplicates()
    dim_payment_methods = (
        pd.concat([dim_payment_methods, tx_methods], ignore_index=True)
        .drop_duplicates()
        .reset_index(drop=True)
    )

    dim_time = _build_dim_time(df_tx)

    # Prepare fact table.
    df_tx["timestamp"] = pd.to_datetime(df_tx["timestamp"], errors="coerce")
    df_tx = df_tx[df_tx["timestamp"].notna()].copy()
    df_tx["time_key"] = df_tx["timestamp"].dt.strftime("%Y%m%d%H%M%S").astype("int64")

    payment_map = dim_payment_methods.copy()
    payment_map["payment_method_key"] = payment_map.index + 1

    fact = df_tx.merge(
        payment_map,
        on=["payment_method", "payment_provider"],
        how="left",
    )

    fact = fact[[
        "transaction_id",
        "time_key",
        "user_id",
        "merchant_id",
        "payment_method_key",
        "amount",
        "currency",
        "status",
        "country",
        "is_international",
        "is_suspicious",
        "suspicious_reason",
        "response_code",
        "processing_time_ms",
    ]].copy()

    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE fact_transactions RESTART IDENTITY CASCADE"))
        conn.execute(text("TRUNCATE TABLE dim_time RESTART IDENTITY CASCADE"))
        conn.execute(text("TRUNCATE TABLE dim_payment_methods RESTART IDENTITY CASCADE"))
        conn.execute(text("TRUNCATE TABLE dim_merchants RESTART IDENTITY CASCADE"))
        conn.execute(text("TRUNCATE TABLE dim_users RESTART IDENTITY CASCADE"))

    users.to_sql("dim_users", engine, if_exists="append", index=False)
    merchants.to_sql("dim_merchants", engine, if_exists="append", index=False)
    payment_map[["payment_method_key", "payment_method", "payment_provider"]].to_sql(
        "dim_payment_methods", engine, if_exists="append", index=False
    )
    dim_time.to_sql("dim_time", engine, if_exists="append", index=False)
    fact.to_sql("fact_transactions", engine, if_exists="append", index=False)

    print(f"Loaded dim_users: {len(users)}")
    print(f"Loaded dim_merchants: {len(merchants)}")
    print(f"Loaded dim_payment_methods: {len(payment_map)}")
    print(f"Loaded dim_time: {len(dim_time)}")
    print(f"Loaded fact_transactions: {len(fact)}")