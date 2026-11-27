
"""
RetailPulse - Silver Layer
Cleans, validates and deduplicates streaming order events.
"""

import json
import logging
from pathlib import Path

import pandas as pd

from processing.data_quality import (
    REQUIRED_ORDER_COLUMNS,
    find_missing_required_records,
    find_invalid_status_records,
    validate_required_columns,
)
from processing.transformations import (
    standardize_text_columns,
    normalize_order_status,
    convert_timestamp_columns,
    remove_duplicate_events,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent

BRONZE_DIR = PROJECT_ROOT / "data" / "bronze" / "streaming_orders"
SILVER_DIR = PROJECT_ROOT / "data" / "silver" / "streaming_orders"

TIMESTAMP_COLUMNS = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
    "simulated_at",
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("retailpulse.silver")


def process_silver():
    """Read Bronze events, clean them and write Silver Parquet."""

    files = list(BRONZE_DIR.glob("*.parquet"))

    if not files:
        raise FileNotFoundError(
            f"No Bronze Parquet files found in {BRONZE_DIR}"
        )

    frames = [pd.read_parquet(file) for file in files]
    df = pd.concat(frames, ignore_index=True)

    total_records = len(df)

    validate_required_columns(df, REQUIRED_ORDER_COLUMNS)

    # Standardize required text fields.
    df = standardize_text_columns(df, REQUIRED_ORDER_COLUMNS)

    # Quarantine records with missing required values.
    missing_records = find_missing_required_records(
        df,
        REQUIRED_ORDER_COLUMNS,
    )

    valid_df = df.loc[
        df[REQUIRED_ORDER_COLUMNS].notna().all(axis=1)
    ].copy()

    # Normalize statuses and quarantine unsupported values.
    valid_df = normalize_order_status(valid_df)

    invalid_status_records = find_invalid_status_records(valid_df)

    invalid_records = pd.concat(
        [missing_records, invalid_status_records],
        ignore_index=True,
    )

    valid_df = valid_df.loc[
        ~valid_df.index.isin(invalid_status_records.index)
    ].copy()

    # Convert available timestamps to UTC.
    valid_df = convert_timestamp_columns(
        valid_df,
        TIMESTAMP_COLUMNS,
    )

    # Remove duplicate events, keeping the first occurrence.
    before_deduplication = len(valid_df)

    valid_df = remove_duplicate_events(valid_df)

    duplicate_count = before_deduplication - len(valid_df)

    # Save Silver data and quarantined records.
    SILVER_DIR.mkdir(parents=True, exist_ok=True)

    silver_file = SILVER_DIR / "silver_orders.parquet"
    quarantine_file = SILVER_DIR / "quarantined_events.parquet"
    report_file = SILVER_DIR / "quality_report.json"

    valid_df.to_parquet(
        silver_file,
        index=False,
        compression="snappy",
    )

    invalid_records.to_parquet(
        quarantine_file,
        index=False,
        compression="snappy",
    )

    report = {
        "source": "Bronze streaming orders",
        "total_input_records": total_records,
        "valid_silver_records": len(valid_df),
        "duplicate_events_removed": duplicate_count,
        "invalid_records_quarantined": len(invalid_records),
        "unique_event_ids": int(valid_df["event_id"].nunique()),
        "missing_values_in_silver": {
            column: int(count)
            for column, count in valid_df.isna().sum().items()
        },
    }

    with open(report_file, "w", encoding="utf-8") as file:
        json.dump(report, file, indent=4, default=str)

    logger.info("Silver processing completed.")
    logger.info("Input records: %s", total_records)
    logger.info("Silver records: %s", len(valid_df))
    logger.info("Duplicates removed: %s", duplicate_count)
    logger.info("Quarantined records: %s", len(invalid_records))
    logger.info("Silver output: %s", silver_file)

    print("\n========== RETAILPULSE SILVER REPORT ==========")
    print(json.dumps(report, indent=4, default=str))


if __name__ == "__main__":
    process_silver()
