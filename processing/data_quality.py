
"""Reusable data-quality checks for RetailPulse."""

import pandas as pd


REQUIRED_ORDER_COLUMNS = [
    "event_id",
    "event_type",
    "order_id",
    "customer_id",
    "order_status",
]

VALID_ORDER_STATUSES = {
    "approved",
    "cancelled",
    "created",
    "delivered",
    "invoiced",
    "processing",
    "shipped",
    "unavailable",
}


def validate_required_columns(df, required_columns=None):
    """Raise an error if required columns are missing."""

    columns = required_columns or REQUIRED_ORDER_COLUMNS

    missing = [
        column for column in columns
        if column not in df.columns
    ]

    if missing:
        raise ValueError(
            f"Missing required columns: {missing}"
        )

    return True


def find_missing_required_records(df, required_columns=None):
    """Return records with missing required values."""

    columns = required_columns or REQUIRED_ORDER_COLUMNS

    validate_required_columns(df, columns)

    return df.loc[
        ~df[columns].notna().all(axis=1)
    ].copy()


def find_invalid_status_records(df):
    """Return records containing unsupported order statuses."""

    if "order_status" not in df.columns:
        raise ValueError(
            "Missing required column: order_status"
        )

    statuses = (
        df["order_status"]
        .astype("string")
        .str.strip()
        .str.lower()
    )

    return df.loc[
        ~statuses.isin(VALID_ORDER_STATUSES)
    ].copy()


def generate_quality_summary(df):
    """Generate a basic data-quality summary."""

    return {
        "total_records": len(df),
        "duplicate_rows": int(df.duplicated().sum()),
        "missing_values": {
            column: int(count)
            for column, count in df.isna().sum().items()
        },
        "column_count": len(df.columns),
    }
