
"""Reusable data transformations for RetailPulse."""

import pandas as pd


TIMESTAMP_COLUMNS = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
    "simulated_at",
]


def standardize_text_columns(df, columns):
    """Trim whitespace and standardize text values."""

    result = df.copy()

    for column in columns:
        if column in result.columns:
            result[column] = (
                result[column]
                .astype("string")
                .str.strip()
            )

    return result


def normalize_order_status(df):
    """Convert order statuses to lowercase."""

    if "order_status" not in df.columns:
        raise ValueError(
            "Missing required column: order_status"
        )

    result = df.copy()

    result["order_status"] = (
        result["order_status"]
        .astype("string")
        .str.strip()
        .str.lower()
    )

    return result


def convert_timestamp_columns(df, columns=None):
    """Convert available timestamp columns to UTC."""

    result = df.copy()
    columns = columns or TIMESTAMP_COLUMNS

    for column in columns:
        if column in result.columns:
            result[column] = pd.to_datetime(
                result[column],
                errors="coerce",
                utc=True,
            )

    return result


def remove_duplicate_events(df):
    """Remove duplicate events using event_id."""

    if "event_id" not in df.columns:
        raise ValueError(
            "Missing required column: event_id"
        )

    result = df.drop_duplicates(
        subset=["event_id"],
        keep="first",
    ).reset_index(drop=True)

    return result


def calculate_delivery_days(df):
    """Calculate delivery duration in days."""

    required = [
        "order_purchase_timestamp",
        "order_delivered_customer_date",
    ]

    missing = [
        column for column in required
        if column not in df.columns
    ]

    if missing:
        raise ValueError(
            f"Missing required columns: {missing}"
        )

    result = convert_timestamp_columns(df, required)

    result["delivery_days"] = (
        result["order_delivered_customer_date"]
        - result["order_purchase_timestamp"]
    ).dt.total_seconds() / 86400

    return result


def classify_delivery_performance(df):
    """Classify delivered orders as on-time or late."""

    required = [
        "order_status",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]

    missing = [
        column for column in required
        if column not in df.columns
    ]

    if missing:
        raise ValueError(
            f"Missing required columns: {missing}"
        )

    result = convert_timestamp_columns(df, required[1:])

    delivered = result["order_status"].eq("delivered")

    has_dates = (
        result["order_delivered_customer_date"].notna()
        & result["order_estimated_delivery_date"].notna()
    )

    result["delivery_performance"] = "not_applicable"

    result.loc[
        delivered & has_dates,
        "delivery_performance",
    ] = "on_time"

    result.loc[
        delivered
        & has_dates
        & (
            result["order_delivered_customer_date"]
            > result["order_estimated_delivery_date"]
        ),
        "delivery_performance",
    ] = "late"

    return result
