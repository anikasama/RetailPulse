
"""
RetailPulse - Gold Layer
Creates business-ready e-commerce analytics from Silver order events.
"""

import json
import logging
from pathlib import Path

import pandas as pd

from processing.transformations import (
    calculate_delivery_days,
    classify_delivery_performance,
)
from processing.aggregations import (
    aggregate_orders_by_status,
    aggregate_daily_order_trends,
    aggregate_delivery_performance,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent

SILVER_FILE = (
    PROJECT_ROOT / "data" / "silver" /
    "streaming_orders" / "silver_orders.parquet"
)

GOLD_DIR = PROJECT_ROOT / "data" / "gold" / "streaming_orders"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("retailpulse.gold")


def create_gold_tables():
    """Generate analytics tables from cleaned Silver records."""

    if not SILVER_FILE.exists():
        raise FileNotFoundError(
            f"Silver data not found: {SILVER_FILE}"
        )

    df = pd.read_parquet(SILVER_FILE)

    if df.empty:
        raise ValueError("Silver dataset contains no records.")

    GOLD_DIR.mkdir(parents=True, exist_ok=True)

    # 1. Calculate delivery duration and performance.
    df = calculate_delivery_days(df)
    df = classify_delivery_performance(df)

    # Exclude negative delivery durations from valid duration metrics.
    invalid_duration = (
        df["delivery_days"].notna()
        & (df["delivery_days"] < 0)
    )

    df.loc[invalid_duration, "delivery_days"] = float("nan")

    df.to_parquet(
        GOLD_DIR / "gold_orders.parquet",
        index=False,
        compression="snappy",
    )

    # 2. Orders grouped by status.
    status_summary = aggregate_orders_by_status(df)

    status_summary.to_parquet(
        GOLD_DIR / "orders_by_status.parquet",
        index=False,
    )

    # 3. Daily order trends.
    daily_trends = aggregate_daily_order_trends(df)

    daily_trends.to_parquet(
        GOLD_DIR / "daily_order_trends.parquet",
        index=False,
    )

    # 4. Delivery performance summary.
    performance_summary = aggregate_delivery_performance(df)

    performance_summary.to_parquet(
        GOLD_DIR / "delivery_performance.parquet",
        index=False,
    )

    # 5. Overall business metrics.
    delivered = df["order_status"].eq("delivered")

    valid_delivery_days = df.loc[
        delivered
        & df["delivery_days"].notna(),
        "delivery_days",
    ]

    delivered_with_estimate = int(
        performance_summary["order_count"].sum()
    )

    late_orders = int(
        performance_summary.loc[
            performance_summary["delivery_performance"].eq("late"),
            "order_count",
        ].sum()
    )

    on_time_orders = int(
        performance_summary.loc[
            performance_summary["delivery_performance"].eq("on_time"),
            "order_count",
        ].sum()
    )

    metrics = {
        "total_unique_orders": int(df["order_id"].nunique()),
        "delivered_orders": int(
            df.loc[delivered, "order_id"].nunique()
        ),
        "average_delivery_days": (
            round(float(valid_delivery_days.mean()), 2)
            if not valid_delivery_days.empty else None
        ),
        "delivery_records_with_estimate": delivered_with_estimate,
        "on_time_orders": on_time_orders,
        "late_orders": late_orders,
        "late_delivery_rate_percent": (
            round(
                late_orders / delivered_with_estimate * 100,
                2,
            )
            if delivered_with_estimate else None
        ),
    }

    with open(
        GOLD_DIR / "business_metrics.json",
        "w",
        encoding="utf-8",
    ) as file:
        json.dump(metrics, file, indent=4)

    # 6. Execution summary.
    logger.info("Gold analytics generation completed.")

    print("\n========== RETAILPULSE GOLD REPORT ==========")
    print(json.dumps(metrics, indent=4))

    print("\nGenerated Gold tables:")
    for file in sorted(GOLD_DIR.iterdir()):
        print(f"- {file.name}")


if __name__ == "__main__":
    create_gold_tables()
