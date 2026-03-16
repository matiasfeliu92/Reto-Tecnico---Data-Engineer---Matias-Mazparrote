"""
Main ETL Pipeline for Transaction Processing

This script runs continuously, generating fake transactions every minute
and processing them through a data pipeline.

TODO: Complete the following functions:
1. clean_data() - Clean and validate the raw transaction data
2. detect_suspicious_transactions() - Identify potentially fraudulent transactions
"""

import time
import os
import importlib
from io import BytesIO
import pandas as pd
from datetime import datetime
from pathlib import Path
from scripts.generate_transactions import generate_transactions
from scripts.load_dw import main as load_to_postgresql


COUNTRY_TO_CURRENCY = {
    "MX": "MXN",
    "BR": "BRL",
    "CO": "COP",
    "AR": "ARS",
    "CL": "CLP",
    "PE": "PEN",
}

HIGH_RISK_COUNTRIES = {"RU", "NG", "UA", "KP", "IR", "SY"}
SECURITY_DECLINE_CODES = {"54", "61", "65"}


# Configuration
TRANSACTIONS_FOLDER = Path("./transactions")
PROCESSED_FOLDER = Path("./processed")
SUSPICIOUS_FOLDER = Path("./suspicious")
INTERVAL_SECONDS = 60  # Generate transactions every 1 minute
TRANSACTIONS_PER_BATCH = 100  # Number of transactions to generate each time
USE_S3_DATALAKE = os.getenv("USE_S3_DATALAKE", "false").lower() == "true"
S3_BUCKET = os.getenv("S3_BUCKET", "")
S3_PREFIX = os.getenv("S3_PREFIX", "transactions").strip("/")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL")  # Optional for S3-compatible storage


def build_s3_client():
    """Create S3 client when configured; fallback to local mode if unavailable."""
    if not USE_S3_DATALAKE:
        return None

    try:
        boto3 = importlib.import_module("boto3")
    except Exception:
        print("WARNING: boto3 is not installed. Falling back to local data lake.")
        return None

    if not S3_BUCKET:
        print("WARNING: S3_BUCKET is empty. Falling back to local data lake.")
        return None

    try:
        return boto3.client("s3", region_name=AWS_REGION, endpoint_url=S3_ENDPOINT_URL)
    except Exception as e:
        print(f"WARNING: Could not create S3 client: {e}. Falling back to local data lake.")
        return None


S3_CLIENT = build_s3_client()


def upload_batch_to_s3(local_file: Path, s3_key: str):
    """Upload local raw transaction batch to S3 data lake."""
    if S3_CLIENT is None:
        return False
    try:
        S3_CLIENT.upload_file(str(local_file), S3_BUCKET, s3_key)
        print(f"Uploaded to S3: s3://{S3_BUCKET}/{s3_key}")
        return True
    except Exception as e:
        print(f"WARNING: Failed to upload batch to S3: {e}")
        return False


def read_csv_from_data_lake(source_ref):
    """Read CSV from local path or S3 URI."""
    source_str = str(source_ref)
    if source_str.startswith("s3://"):
        if S3_CLIENT is None:
            raise RuntimeError("S3 source detected but S3 client is not configured")

        bucket_and_key = source_str[5:]
        bucket, key = bucket_and_key.split("/", 1)
        obj = S3_CLIENT.get_object(Bucket=bucket, Key=key)
        return pd.read_csv(BytesIO(obj["Body"].read()))

    return pd.read_csv(source_ref)


def setup_folders():
    """Create necessary folders if they don't exist"""
    TRANSACTIONS_FOLDER.mkdir(exist_ok=True)
    PROCESSED_FOLDER.mkdir(exist_ok=True)
    SUSPICIOUS_FOLDER.mkdir(exist_ok=True)
    print(f"Folders initialized:")
    print(f"  - Data Lake: {TRANSACTIONS_FOLDER}")
    print(f"  - Processed: {PROCESSED_FOLDER}")
    print(f"  - Suspicious: {SUSPICIOUS_FOLDER}")


def generate_batch():
    """Generate a batch of fake transactions and save to data lake"""
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = TRANSACTIONS_FOLDER / f"transactions_{timestamp}.csv"

    print(f"\n[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Generating {TRANSACTIONS_PER_BATCH} transactions...")
    df = generate_transactions(TRANSACTIONS_PER_BATCH)
    df.to_csv(filename, index=False)
    print(f"Saved to: {filename}")

    if S3_CLIENT is not None:
        s3_key = f"{S3_PREFIX}/transactions_{timestamp}.csv" if S3_PREFIX else f"transactions_{timestamp}.csv"
        uploaded = upload_batch_to_s3(filename, s3_key)
        if uploaded:
            return f"s3://{S3_BUCKET}/{s3_key}"

    return filename


def clean_data(df):
    """
    Returns:
        pd.DataFrame: Cleaned transaction data
    """
    if df is None or df.empty:
        return pd.DataFrame()

    df_clean = df.copy()

    # Normalize text columns and standardize country/currency formats.
    text_columns = [
        "transaction_id",
        "status",
        "currency",
        "country",
        "payment_method",
        "payment_provider",
        "response_code",
        "response_message",
        "device_type",
        "ip_address",
        "user_agent",
        "category",
    ]
    for col in text_columns:
        if col in df_clean.columns:
            df_clean[col] = df_clean[col].astype("string").str.strip()

    if "status" in df_clean.columns:
        df_clean["status"] = df_clean["status"].str.lower()
    if "currency" in df_clean.columns:
        df_clean["currency"] = df_clean["currency"].str.upper()
    if "country" in df_clean.columns:
        df_clean["country"] = df_clean["country"].str.upper()

    # Remove exact duplicates, then deduplicate by transaction_id keeping latest timestamp.
    df_clean = df_clean.drop_duplicates().copy()

    if "timestamp" in df_clean.columns:
        df_clean["timestamp"] = pd.to_datetime(df_clean["timestamp"], errors="coerce")
    if "settlement_date" in df_clean.columns:
        df_clean["settlement_date"] = pd.to_datetime(df_clean["settlement_date"], errors="coerce")

    if "transaction_id" in df_clean.columns:
        if "timestamp" in df_clean.columns:
            df_clean = df_clean.sort_values("timestamp")
        df_clean = df_clean.drop_duplicates(subset=["transaction_id"], keep="last")

    # Coerce numeric columns to correct dtype.
    numeric_columns = [
        "user_id",
        "merchant_id",
        "amount",
        "fee_percentage",
        "transaction_fee",
        "net_amount",
        "attempt_number",
        "processing_time_ms",
        "installments",
    ]
    for col in numeric_columns:
        if col in df_clean.columns:
            df_clean[col] = pd.to_numeric(df_clean[col], errors="coerce")

    if "is_international" in df_clean.columns:
        df_clean["is_international"] = (
            df_clean["is_international"].astype("string").str.lower().map({"true": True, "false": False})
        )
    if "three_ds_verified" in df_clean.columns:
        df_clean["three_ds_verified"] = (
            df_clean["three_ds_verified"].astype("string").str.lower().map({"true": True, "false": False})
        )

    # Fill required fields and remove rows with irreparable missing identifiers.
    required_ids = [c for c in ["transaction_id", "user_id", "merchant_id", "timestamp"] if c in df_clean.columns]
    if required_ids:
        df_clean = df_clean.dropna(subset=required_ids)

    if "currency" in df_clean.columns:
        if "country" in df_clean.columns:
            inferred_currency = df_clean["country"].map(COUNTRY_TO_CURRENCY)
            df_clean["currency"] = df_clean["currency"].fillna(inferred_currency)
        df_clean["currency"] = df_clean["currency"].fillna("USD")

    if "ip_address" in df_clean.columns:
        df_clean["ip_address"] = df_clean["ip_address"].fillna("0.0.0.0")

    if "attempt_number" in df_clean.columns:
        df_clean["attempt_number"] = df_clean["attempt_number"].fillna(1).clip(lower=1).astype(int)

    if "processing_time_ms" in df_clean.columns:
        median_processing = df_clean["processing_time_ms"].median()
        median_processing = 1000 if pd.isna(median_processing) else median_processing
        df_clean["processing_time_ms"] = (
            df_clean["processing_time_ms"].fillna(median_processing).clip(lower=10, upper=10000)
        )

    if "amount" in df_clean.columns:
        # Remove impossible values and winsorize heavy outliers by IQR to keep signal.
        df_clean = df_clean[df_clean["amount"].notna()].copy()
        df_clean = df_clean[df_clean["amount"] > 0].copy()

        q1 = df_clean["amount"].quantile(0.25)
        q3 = df_clean["amount"].quantile(0.75)
        iqr = q3 - q1
        if pd.notna(iqr) and iqr > 0:
            upper_cap = q3 + 3 * iqr
            lower_cap = max(0, q1 - 1.5 * iqr)
            df_clean["amount"] = df_clean["amount"].clip(lower=lower_cap, upper=upper_cap)

    if "status" in df_clean.columns:
        valid_status = {"approved", "declined", "pending", "refunded", "cancelled"}
        df_clean = df_clean[df_clean["status"].isin(valid_status)].copy()

    if "country" in df_clean.columns:
        df_clean["country"] = df_clean["country"].fillna("UN")
        df_clean.loc[df_clean["country"].str.len() != 2, "country"] = "UN"

    if "currency" in df_clean.columns:
        df_clean.loc[df_clean["currency"].str.len() != 3, "currency"] = "USD"

    # Recompute financial columns to avoid inconsistent values after cleaning.
    if "fee_percentage" in df_clean.columns:
        df_clean["fee_percentage"] = df_clean["fee_percentage"].fillna(0).clip(lower=0)
    else:
        df_clean["fee_percentage"] = 0.0

    if "transaction_fee" not in df_clean.columns:
        df_clean["transaction_fee"] = 0.0
    if "net_amount" not in df_clean.columns:
        df_clean["net_amount"] = 0.0

    if "status" in df_clean.columns and "amount" in df_clean.columns:
        approved_mask = df_clean["status"] == "approved"
        df_clean.loc[approved_mask, "transaction_fee"] = (
            df_clean.loc[approved_mask, "amount"] * df_clean.loc[approved_mask, "fee_percentage"] / 100
        ).round(2)
        df_clean.loc[approved_mask, "net_amount"] = (
            df_clean.loc[approved_mask, "amount"] - df_clean.loc[approved_mask, "transaction_fee"]
        ).round(2)
        df_clean.loc[~approved_mask, "transaction_fee"] = 0.0
        df_clean.loc[~approved_mask, "net_amount"] = 0.0

    return df_clean.reset_index(drop=True)


def detect_suspicious_transactions(df):
    """
    Returns:
        tuple: (normal_df, suspicious_df) - DataFrames split by suspicion status
    """
    if df is None or df.empty:
        return pd.DataFrame(), pd.DataFrame()

    df_eval = df.copy()

    if "timestamp" in df_eval.columns:
        df_eval["timestamp"] = pd.to_datetime(df_eval["timestamp"], errors="coerce")

    df_eval["is_suspicious"] = False
    df_eval["suspicious_reason"] = ""

    def flag(mask, reason):
        if mask.any():
            df_eval.loc[mask, "is_suspicious"] = True
            df_eval.loc[mask, "suspicious_reason"] = df_eval.loc[mask, "suspicious_reason"].apply(
                lambda r: reason if not r else f"{r}|{reason}"
            )

    # 1) Unusually high amount: robust threshold by MAD + hard cap.
    if "amount" in df_eval.columns:
        median_amount = df_eval["amount"].median()
        mad = (df_eval["amount"] - median_amount).abs().median()
        dynamic_threshold = median_amount + (8 * mad if pd.notna(mad) and mad > 0 else 0)
        high_amount_threshold = max(1500.0, float(dynamic_threshold))
        flag(df_eval["amount"] >= high_amount_threshold, "high_amount")

    # 2) Multiple failed attempts from same user in short time window.
    if all(c in df_eval.columns for c in ["user_id", "status", "attempt_number", "timestamp"]):
        failed = df_eval[df_eval["status"] == "declined"].copy()
        if not failed.empty:
            failed = failed.sort_values(["user_id", "timestamp"])
            failed["window"] = failed["timestamp"].dt.floor("10min")
            failed_attempts = failed.groupby(["user_id", "window"]).size().rename("decline_count").reset_index()
            failed_attempts = failed_attempts[failed_attempts["decline_count"] >= 3]
            if not failed_attempts.empty:
                flagged_users = set(failed_attempts["user_id"].tolist())
                flagged_windows = set(failed_attempts["window"].tolist())
                mask = (
                    (df_eval["status"] == "declined")
                    & (df_eval["user_id"].isin(flagged_users))
                    & (df_eval["timestamp"].dt.floor("10min").isin(flagged_windows))
                )
                flag(mask, "multiple_failed_attempts")

    # 3) Security-related decline codes.
    if all(c in df_eval.columns for c in ["status", "response_code"]):
        mask = (df_eval["status"] == "declined") & (df_eval["response_code"].astype("string").isin(SECURITY_DECLINE_CODES))
        flag(mask, "security_decline_code")

    # 4) Anomalous high frequency by same user and merchant in one minute.
    if all(c in df_eval.columns for c in ["user_id", "merchant_id", "timestamp"]):
        freq = (
            df_eval.assign(minute_bucket=df_eval["timestamp"].dt.floor("min"))
            .groupby(["user_id", "merchant_id", "minute_bucket"]).size()
            .rename("tx_per_min")
            .reset_index()
        )
        hot = freq[freq["tx_per_min"] >= 4]
        if not hot.empty:
            merged = df_eval.assign(minute_bucket=df_eval["timestamp"].dt.floor("min")).merge(
                hot, on=["user_id", "merchant_id", "minute_bucket"], how="left"
            )
            flag(merged["tx_per_min"].fillna(0) >= 4, "high_frequency_pattern")

    # 5) High-risk international transactions.
    if all(c in df_eval.columns for c in ["is_international", "country", "amount"]):
        mask = (
            (df_eval["is_international"] == True)
            & ((df_eval["country"].isin(HIGH_RISK_COUNTRIES)) | (df_eval["amount"] >= 800))
        )
        flag(mask, "high_risk_international")

    # 6) Very high processing time combined with non-approved status (possible manual review/fraud queue).
    if all(c in df_eval.columns for c in ["processing_time_ms", "status"]):
        mask = (df_eval["processing_time_ms"] >= 2500) & (df_eval["status"] != "approved")
        flag(mask, "processing_time_anomaly")

    suspicious_df = df_eval[df_eval["is_suspicious"]].copy()
    normal_df = df_eval[~df_eval["is_suspicious"]].copy()

    return normal_df.reset_index(drop=True), suspicious_df.reset_index(drop=True)


def process_batch(raw_source):
    """
    Process a batch of transactions through the ETL pipeline

    Args:
        raw_source (Path | str): Local path or S3 URI to the raw transaction CSV file
    """
    try:
        # Read raw data from data lake
        print(f"Reading data from: {raw_source}")
        df_raw = read_csv_from_data_lake(raw_source)
        print(f"Loaded {len(df_raw)} transactions")

        # Step 1: Clean the data
        print("Cleaning data...")
        df_clean = clean_data(df_raw)
        print(f"Cleaned {len(df_clean)} transactions")

        # Step 2: Detect suspicious transactions
        print("Detecting suspicious transactions...")
        df_normal, df_suspicious = detect_suspicious_transactions(df_clean)
        print(f"Found {len(df_suspicious)} suspicious transactions")
        print(f"Found {len(df_normal)} normal transactions")

        # Save processed results
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

        if len(df_normal) > 0:
            normal_file = PROCESSED_FOLDER / f"processed_{timestamp}.csv"
            df_normal.to_csv(normal_file, index=False)
            print(f"Saved normal transactions to: {normal_file}")

        if len(df_suspicious) > 0:
            suspicious_file = SUSPICIOUS_FOLDER / f"suspicious_{timestamp}.csv"
            df_suspicious.to_csv(suspicious_file, index=False)
            print(f"WARNING: Saved suspicious transactions to: {suspicious_file}")

        print(f"Batch processing completed successfully")

    except NotImplementedError as e:
        print(f"WARNING: Skipping processing: {e}")
    except Exception as e:
        print(f"ERROR: Error processing batch: {e}")


def main():
    """Main loop - generates and processes transactions every minute"""
    print("="*60)
    print("Transaction Processing Pipeline")
    print("="*60)

    setup_folders()

    if S3_CLIENT is not None:
        print(f"Data Lake mode: AWS S3 (s3://{S3_BUCKET}/{S3_PREFIX})")
    else:
        print(f"Data Lake mode: Local folder ({TRANSACTIONS_FOLDER})")

    print(f"\nStarting continuous processing (every {INTERVAL_SECONDS} seconds)")
    print("Press Ctrl+C to stop\n")

    batch_count = 0

    try:
        while True:
            batch_count += 1
            print(f"\n{'='*60}")
            print(f"BATCH #{batch_count}")
            print(f"{'='*60}")

            # Generate new transactions
            raw_file = generate_batch()

            # Process the batch
            process_batch(raw_file)

            # Wait for next interval
            print(f"\nWaiting {INTERVAL_SECONDS} seconds until next batch...")
            time.sleep(INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print("\n\nPipeline stopped by user")
        print(f"Total batches processed: {batch_count}")


if __name__ == "__main__":
    main()
    load_to_postgresql()