
"""Reusable business aggregations for RetailPulse."""

import pandas as pd


def aggregate_orders_by_status(df):
    """Count unique orders grouped by order status."""

    required = ["order_id", "order_status"]
    missing = [column for column in required if column not in df.columns]

    if missing:
        raise ValueError(f"Missing required columns: {missing}")

    return (
        df.groupby("order_status")
        .agg(order_count=("order_id", "nunique"))
        .reset_index()
        .sort_values("order_count", ascending=False)
        .reset_index(drop=True)
    )


def aggregate_daily_order_trends(df):
    """Count unique orders by purchase date."""

    required = ["order_id", "order_purchase_timestamp"]
    missing = [column for column in required if column not in df.columns]

    if missing:
        raise ValueError(f"Missing required columns: {missing}")

    result = df.dropna(subset=["order_purchase_timestamp"]).copy()

    result["order_date"] = pd.to_datetime(
        result["order_purchase_timestamp"],
        errors="coerce",
        utc=True,
    ).dt.strftime("%Y-%m-%d")

    result = result.dropna(subset=["order_date"])

    return (
        result.groupby("order_date")
        .agg(order_count=("order_id", "nunique"))
        .reset_index()
        .sort_values("order_date")
        .reset_index(drop=True)
    )


def aggregate_delivery_performance(df):
    """Count unique delivered orders by delivery performance."""

    required = ["order_id", "order_status", "delivery_performance",
                "order_delivered_customer_date",
                "order_estimated_delivery_date"]

    missing = [column for column in required if column not in df.columns]

    if missing:
        raise ValueError(f"Missing required columns: {missing}")

    delivered = df[
        df["order_status"].eq("delivered")
        & df["order_delivered_customer_date"].notna()
        & df["order_estimated_delivery_date"].notna()
    ]

    return (
        delivered.groupby("delivery_performance")
        .agg(order_count=("order_id", "nunique"))
        .reset_index()
    )
