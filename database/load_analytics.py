
"""
RetailPulse - Gold to PostgreSQL Loader.

Loads Gold-layer Parquet analytics into PostgreSQL.
The load is transactional and replaces the previous analytics snapshot.
"""

import json
import logging
from pathlib import Path

import pandas as pd
from psycopg.types.json import Jsonb

from config.settings import GOLD_DATA_DIR
from database.connection import get_connection


PROJECT_ROOT = Path(__file__).resolve().parent.parent

GOLD_DIR = GOLD_DATA_DIR / "streaming_orders"
SCHEMA_FILE = PROJECT_ROOT / "database" / "schema.sql"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("retailpulse.database")


def read_gold_file(filename):
    """Read a Gold Parquet file and validate its existence."""

    path = GOLD_DIR / filename

    if not path.exists():
        raise FileNotFoundError(f"Gold file not found: {path}")

    return pd.read_parquet(path)


def clean_value(value):
    """Convert pandas missing values and timestamps for PostgreSQL."""

    if pd.isna(value):
        return None

    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()

    if hasattr(value, "item"):
        return value.item()

    return value


def load_table(cursor, dataframe, table_name, columns):
    """Replace a summary table with its current Gold snapshot."""

    cursor.execute(f"TRUNCATE TABLE {table_name}")

    if dataframe.empty:
        logger.warning("%s contains no records.", table_name)
        return

    placeholders = ", ".join(["%s"] * len(columns))
    column_names = ", ".join(columns)

    query = (
        f"INSERT INTO {table_name} ({column_names}) "
        f"VALUES ({placeholders})"
    )

    records = [
        tuple(clean_value(row[column]) for column in columns)
        for _, row in dataframe.iterrows()
    ]

    cursor.executemany(query, records)

    logger.info("Loaded %s rows into %s.", len(records), table_name)


def load_gold_orders(cursor, dataframe):
    """Load Gold order-level records."""

    required_columns = [
        "event_id",
        "event_type",
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "simulated_at",
        "source",
        "delivery_days",
        "delivery_performance",
    ]

    missing = set(required_columns) - set(dataframe.columns)

    if missing:
        raise ValueError(
            f"Gold orders missing required columns: {sorted(missing)}"
        )

    cursor.execute("TRUNCATE TABLE gold_orders")

    records = [
        tuple(clean_value(row[column]) for column in required_columns)
        for _, row in dataframe.iterrows()
    ]

    if records:
        placeholders = ", ".join(["%s"] * len(required_columns))
        columns = ", ".join(required_columns)

        query = (
            f"INSERT INTO gold_orders ({columns}) "
            f"VALUES ({placeholders})"
        )

        cursor.executemany(query, records)

    logger.info("Loaded %s order records.", len(records))


def load_business_metrics(cursor, metrics):
    """Store business metrics as JSONB values."""

    cursor.execute("TRUNCATE TABLE business_metrics")

    records = [
        (name, Jsonb(value))
        for name, value in metrics.items()
    ]

    if records:
        cursor.executemany(
            """
            INSERT INTO business_metrics (metric_name, metric_value)
            VALUES (%s, %s)
            """,
            records,
        )

    logger.info("Loaded %s business metrics.", len(records))


def load_analytics():
    """Load all Gold analytics into PostgreSQL."""

    metrics_path = GOLD_DIR / "business_metrics.json"

    if not metrics_path.exists():
        raise FileNotFoundError(
            f"Business metrics file not found: {metrics_path}"
        )

    gold_orders = read_gold_file("gold_orders.parquet")
    status_summary = read_gold_file("orders_by_status.parquet")
    daily_trends = read_gold_file("daily_order_trends.parquet")
    delivery_summary = read_gold_file("delivery_performance.parquet")

    with open(metrics_path, "r", encoding="utf-8") as file:
        metrics = json.load(file)

    with SCHEMA_FILE.open("r", encoding="utf-8") as file:
        schema_sql = file.read()

    # One transaction: schema and all analytics load together.
    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(schema_sql)

            load_gold_orders(cursor, gold_orders)

            load_table(
                cursor,
                status_summary,
                "orders_by_status",
                ["order_status", "order_count"],
            )

            load_table(
                cursor,
                daily_trends,
                "daily_order_trends",
                ["order_date", "order_count"],
            )

            load_table(
                cursor,
                delivery_summary,
                "delivery_performance",
                ["delivery_performance", "order_count"],
            )

            load_business_metrics(cursor, metrics)

    print("\n========== RETAILPULSE DATABASE LOAD ==========")
    print(f"Gold orders loaded: {len(gold_orders)}")
    print(f"Status groups loaded: {len(status_summary)}")
    print(f"Daily trend records loaded: {len(daily_trends)}")
    print(f"Delivery groups loaded: {len(delivery_summary)}")
    print(f"Business metrics loaded: {len(metrics)}")
    print("PostgreSQL analytics load completed successfully.")


if __name__ == "__main__":
    load_analytics()
