
"""
RetailPulse - Batch Gold to PostgreSQL Loader.

Loads six batch Gold Parquet tables into separate PostgreSQL
warehouse tables.

The load is transactional. Existing streaming analytics
tables are not modified.
"""

import logging
from pathlib import Path

import pandas as pd

from database.connection import get_connection


PROJECT_ROOT = Path(__file__).resolve().parent.parent
GOLD_DIR = PROJECT_ROOT / "data" / "gold" / "warehouse"
SCHEMA_FILE = PROJECT_ROOT / "database" / "schema.sql"


BATCH_TABLES = {
    "batch_dim_customers": {
        "file": "dim_customers",
        "columns": [
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        ],
    },
    "batch_dim_products": {
        "file": "dim_products",
        "columns": [
            "product_id",
            "product_category_name",
            "product_category_name_english",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        ],
    },
    "batch_dim_sellers": {
        "file": "dim_sellers",
        "columns": [
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state",
        ],
    },
    "batch_dim_date": {
        "file": "dim_date",
        "columns": [
            "date_key",
            "date",
            "year",
            "quarter",
            "month",
            "day",
            "day_name",
        ],
    },
    "batch_fact_orders": {
        "file": "fact_orders",
        "columns": [
            "order_id",
            "customer_id",
            "date_key",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
            "delivery_days",
            "delivery_performance",
            "total_payment",
            "payment_count",
            "max_installments",
            "average_review_score",
            "review_count",
        ],
    },
    "batch_fact_order_items": {
        "file": "fact_order_items",
        "columns": [
            "order_id",
            "order_item_id",
            "customer_id",
            "product_id",
            "seller_id",
            "date_key",
            "price",
            "freight_value",
            "item_total_value",
        ],
    },
}


# Dimensions before facts: satisfies foreign-key dependencies.
LOAD_ORDER = list(BATCH_TABLES.keys())

# All six tables are truncated together in one statement.
TRUNCATE_TABLES = ", ".join(LOAD_ORDER)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("retailpulse.batch_loader")


def read_gold_table(table_name):
    """Read and validate one Spark Gold Parquet directory."""

    config = BATCH_TABLES[table_name]
    path = GOLD_DIR / config["file"]

    if not path.exists() or not path.is_dir():
        raise FileNotFoundError(
            f"Gold table directory not found: {path}"
        )

    dataframe = pd.read_parquet(path)

    expected_columns = config["columns"]
    missing_columns = (
        set(expected_columns) - set(dataframe.columns)
    )

    if missing_columns:
        raise ValueError(
            f"{table_name} is missing columns: "
            f"{sorted(missing_columns)}"
        )

    dataframe = dataframe[expected_columns]

    logger.info(
        "Read %s rows from %s.",
        len(dataframe),
        config["file"],
    )

    return dataframe


def clean_value(value):
    """Convert pandas and NumPy values for PostgreSQL."""

    if value is None:
        return None

    if pd.isna(value):
        return None

    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()

    if hasattr(value, "item"):
        return value.item()

    return value


def load_dataframe(cursor, table_name, dataframe, columns):
    """Insert DataFrame records using parameterized SQL."""

    column_names = ", ".join(columns)
    placeholders = ", ".join(["%s"] * len(columns))

    query = (
        f"INSERT INTO {table_name} "
        f"({column_names}) VALUES ({placeholders})"
    )

    records = (
        tuple(clean_value(value) for value in row)
        for row in dataframe.itertuples(
            index=False,
            name=None,
        )
    )

    cursor.executemany(query, records)

    logger.info(
        "Inserted %s rows into %s.",
        len(dataframe),
        table_name,
    )


def load_batch_warehouse():
    """Load all batch Gold tables in one transaction."""

    logger.info("Starting RetailPulse batch warehouse load.")

    if not SCHEMA_FILE.exists():
        raise FileNotFoundError(
            f"Schema file not found: {SCHEMA_FILE}"
        )

    # Read and validate every Gold table before database changes.
    dataframes = {
        table_name: read_gold_table(table_name)
        for table_name in LOAD_ORDER
    }

    with SCHEMA_FILE.open("r", encoding="utf-8") as file:
        schema_sql = file.read()

    database_counts = {}

    # Failures inside this context roll back the transaction.
    with get_connection() as connection:
        with connection.cursor() as cursor:

            cursor.execute("SET TIME ZONE 'UTC'")

            # Create tables and indexes if they do not exist.
            cursor.execute(schema_sql)

            # Truncate all six related tables in one statement.
            # Streaming analytics tables are not included.
            cursor.execute(
                f"TRUNCATE TABLE {TRUNCATE_TABLES}"
            )

            # Load dimensions first, followed by fact tables.
            for table_name in LOAD_ORDER:
                config = BATCH_TABLES[table_name]

                load_dataframe(
                    cursor,
                    table_name,
                    dataframes[table_name],
                    config["columns"],
                )

            # Verify row counts before committing.
            for table_name in LOAD_ORDER:
                cursor.execute(
                    f"SELECT COUNT(*) FROM {table_name}"
                )

                actual_count = cursor.fetchone()[0]
                expected_count = len(dataframes[table_name])

                database_counts[table_name] = actual_count

                if actual_count != expected_count:
                    raise RuntimeError(
                        f"Row-count mismatch in {table_name}: "
                        f"expected {expected_count}, "
                        f"found {actual_count}"
                    )

    # Reached only after the transaction commits successfully.
    print("\n========================================")
    print(" RETAILPULSE BATCH WAREHOUSE LOAD")
    print("========================================")

    for table_name, count in database_counts.items():
        print(f"{table_name}: {count:,} rows")

    print("\nBatch warehouse loaded and verified successfully.")


if __name__ == "__main__":
    load_batch_warehouse()
