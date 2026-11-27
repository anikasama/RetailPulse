
from pathlib import Path
import json
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel


# =========================================================
# CONFIGURATION
# =========================================================

ROOT = Path(__file__).resolve().parents[1]

BRONZE = ROOT / "data" / "bronze"
SILVER = ROOT / "data" / "silver" / "batch"
GOLD = ROOT / "data" / "gold" / "warehouse"
REPORTS = ROOT / "data" / "reports"

SOURCE_TABLES = [
    "customers",
    "geolocation",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "products",
    "sellers",
    "category_translation"
]

TIMESTAMP_COLUMNS = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
]


# =========================================================
# SPARK SESSION
# =========================================================

def create_spark():
    return (
        SparkSession.builder
        .appName("RetailPulse-Batch-Lakehouse")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


# =========================================================
# COMMON FUNCTIONS
# =========================================================

def read_table(spark, name):
    path = BRONZE / name

    if not path.exists():
        raise FileNotFoundError(
            f"Required Bronze dataset not found: {path}"
        )

    return spark.read.parquet(str(path))


def clean_text(df, columns):
    for column in columns:
        df = df.withColumn(
            column,
            F.when(
                F.trim(F.col(column)) == "",
                None
            ).otherwise(F.trim(F.col(column)))
        )

    return df


def cast_numeric(df, columns, data_type="double"):
    for column in columns:
        df = df.withColumn(
            column,
            F.expr(f"try_cast(`{column}` AS {data_type})")
        )

    return df


def remove_metadata(df):
    metadata = [
        "_ingested_at",
        "_source_file",
        "_batch_id"
    ]

    existing = [
        column for column in metadata
        if column in df.columns
    ]

    return df.drop(*existing)


def deduplicate(df, keys):
    return df.dropDuplicates(keys)


def save_table(df, path):
    (
        df.write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(str(path))
    )


def count_rows(df):
    return df.count()


def null_count(df, column):
    return df.filter(F.col(column).isNull()).count()


def duplicate_count(df, keys):
    return (
        df.count()
        - df.select(*keys).distinct().count()
    )


# =========================================================
# BRONZE TO SILVER
# =========================================================

def build_silver(spark):

    print("\n[1/6] Reading Bronze datasets...")

    raw = {
        name: read_table(spark, name)
        for name in SOURCE_TABLES
    }

    raw_review_count = raw["order_reviews"].count()
    raw_review_distinct_ids = (
        raw["order_reviews"]
        .select("review_id")
        .distinct()
        .count()
    )

    print("[2/6] Cleaning and standardizing datasets...")

    # -----------------------------------------------------
    # CUSTOMERS
    # -----------------------------------------------------

    customers = clean_text(
        raw["customers"],
        [
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state"
        ]
    )

    customers = deduplicate(
        customers,
        ["customer_id"]
    )

    customers = remove_metadata(customers)

    # -----------------------------------------------------
    # GEOLOCATION
    # -----------------------------------------------------

    geolocation = clean_text(
        raw["geolocation"],
        [
            "geolocation_zip_code_prefix",
            "geolocation_city",
            "geolocation_state"
        ]
    )

    geolocation = cast_numeric(
        geolocation,
        [
            "geolocation_lat",
            "geolocation_lng"
        ]
    )

    geolocation = remove_metadata(geolocation)

    # -----------------------------------------------------
    # ORDERS
    # -----------------------------------------------------

    orders = clean_text(
        raw["orders"],
        [
            "order_id",
            "customer_id",
            "order_status"
        ]
    )

    orders = deduplicate(
        orders,
        ["order_id"]
    )

    for column in TIMESTAMP_COLUMNS:
        orders = orders.withColumn(
            column,
            F.try_to_timestamp(F.col(column))
        )

    orders = orders.withColumn(
        "order_status",
        F.lower(F.col("order_status"))
    )

    orders = remove_metadata(orders)

    # -----------------------------------------------------
    # ORDER ITEMS
    # -----------------------------------------------------

    items = clean_text(
        raw["order_items"],
        [
            "order_id",
            "product_id",
            "seller_id"
        ]
    )

    items = cast_numeric(
        items,
        ["price", "freight_value"]
    )

    items = cast_numeric(
        items,
        ["order_item_id"],
        "int"
    )

    items = deduplicate(
        items,
        ["order_id", "order_item_id"]
    )

    items = remove_metadata(items)

    # -----------------------------------------------------
    # PAYMENTS
    # -----------------------------------------------------

    payments = clean_text(
        raw["order_payments"],
        [
            "order_id",
            "payment_type"
        ]
    )

    payments = cast_numeric(
        payments,
        ["payment_value"]
    )

    payments = cast_numeric(
        payments,
        [
            "payment_sequential",
            "payment_installments"
        ],
        "int"
    )

    payments = deduplicate(
        payments,
        ["order_id", "payment_sequential"]
    )

    payments = remove_metadata(payments)

    # -----------------------------------------------------
    # REVIEWS
    # -----------------------------------------------------

    reviews = clean_text(
        raw["order_reviews"],
        [
            "review_id",
            "order_id"
        ]
    )

    reviews = cast_numeric(
        reviews,
        ["review_score"],
        "int"
    )

    reviews = reviews.withColumn(
        "review_creation_date",
        F.try_to_timestamp(
            F.col("review_creation_date")
        )
    )

    reviews = reviews.withColumn(
        "review_answer_timestamp",
        F.try_to_timestamp(
            F.col("review_answer_timestamp")
        )
    )

    # Keep the most recently answered record for a
    # repeated review ID. Use creation date as tie-breaker.
    review_window = (
        Window
        .partitionBy("review_id")
        .orderBy(
            F.col("review_answer_timestamp").desc_nulls_last(),
            F.col("review_creation_date").desc_nulls_last(),
            F.col("order_id").asc_nulls_last()
        )
    )

    reviews = (
        reviews
        .withColumn(
            "_review_rank",
            F.row_number().over(review_window)
        )
        .filter(F.col("_review_rank") == 1)
        .drop("_review_rank")
    )

    reviews = remove_metadata(reviews)

    # -----------------------------------------------------
    # PRODUCTS
    # -----------------------------------------------------

    products = clean_text(
        raw["products"],
        [
            "product_id",
            "product_category_name"
        ]
    )

    products = cast_numeric(
        products,
        [
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm"
        ]
    )

    products = deduplicate(
        products,
        ["product_id"]
    )

    products = remove_metadata(products)

    # -----------------------------------------------------
    # SELLERS
    # -----------------------------------------------------

    sellers = clean_text(
        raw["sellers"],
        [
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state"
        ]
    )

    sellers = deduplicate(
        sellers,
        ["seller_id"]
    )

    sellers = remove_metadata(sellers)

    # -----------------------------------------------------
    # CATEGORY TRANSLATION
    # -----------------------------------------------------

    categories = clean_text(
        raw["category_translation"],
        [
            "product_category_name",
            "product_category_name_english"
        ]
    )

    categories = deduplicate(
        categories,
        ["product_category_name"]
    )

    categories = remove_metadata(categories)

    silver_tables = {
        "customers": customers,
        "geolocation": geolocation,
        "orders": orders,
        "order_items": items,
        "order_payments": payments,
        "order_reviews": reviews,
        "products": products,
        "sellers": sellers,
        "category_translation": categories
    }

    SILVER.mkdir(parents=True, exist_ok=True)

    for name, df in silver_tables.items():
        save_table(
            df,
            SILVER / name
        )

    review_stats = {
        "bronze_review_rows": raw_review_count,
        "bronze_distinct_review_ids": raw_review_distinct_ids,
        "duplicate_review_id_rows": (
            raw_review_count - raw_review_distinct_ids
        ),
        "silver_review_rows": reviews.count()
    }

    return silver_tables, review_stats


# =========================================================
# GOLD DIMENSIONS
# =========================================================

def build_dimensions(silver):

    print("[3/6] Building Gold dimensions...")

    customers = silver["customers"]
    products = silver["products"]
    sellers = silver["sellers"]
    categories = silver["category_translation"]
    orders = silver["orders"]

    dim_customers = customers.select(
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
    )

    dim_products = (
        products.alias("p")
        .join(
            categories.alias("c"),
            F.col("p.product_category_name")
            == F.col("c.product_category_name"),
            "left"
        )
        .select(
            F.col("p.product_id"),
            F.col("p.product_category_name"),
            F.col("c.product_category_name_english"),
            F.col("p.product_weight_g"),
            F.col("p.product_length_cm"),
            F.col("p.product_height_cm"),
            F.col("p.product_width_cm")
        )
    )

    dim_sellers = sellers.select(
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state"
    )

    dim_date = (
        orders
        .select(
            F.to_date(
                "order_purchase_timestamp"
            ).alias("date")
        )
        .filter(F.col("date").isNotNull())
        .distinct()
        .select(
            F.date_format(
                "date",
                "yyyyMMdd"
            ).cast("integer").alias("date_key"),
            "date",
            F.year("date").alias("year"),
            F.quarter("date").alias("quarter"),
            F.month("date").alias("month"),
            F.dayofmonth("date").alias("day"),
            F.date_format(
                "date",
                "EEEE"
            ).alias("day_name")
        )
    )

    return {
        "dim_customers": dim_customers,
        "dim_products": dim_products,
        "dim_sellers": dim_sellers,
        "dim_date": dim_date
    }


# =========================================================
# GOLD FACT TABLES
# =========================================================

def build_facts(silver):

    print("[4/6] Aggregating payments and reviews...")

    orders = silver["orders"]
    items = silver["order_items"]
    payments = silver["order_payments"]
    reviews = silver["order_reviews"]

    payment_summary = (
        payments
        .groupBy("order_id")
        .agg(
            F.sum("payment_value").alias("total_payment"),
            F.count("*").alias("payment_count"),
            F.max(
                "payment_installments"
            ).alias("max_installments")
        )
    )

    review_summary = (
        reviews
        .groupBy("order_id")
        .agg(
            F.avg(
                "review_score"
            ).alias("average_review_score"),
            F.count("*").alias("review_count")
        )
    )

    print("[5/6] Building Gold fact tables...")

    order_metrics = (
        orders
        .join(
            payment_summary,
            "order_id",
            "left"
        )
        .join(
            review_summary,
            "order_id",
            "left"
        )
        .withColumn(
            "delivery_days",
            F.when(
                F.col("order_delivered_customer_date").isNotNull()
                & F.col("order_purchase_timestamp").isNotNull(),
                F.datediff(
                    F.to_date("order_delivered_customer_date"),
                    F.to_date("order_purchase_timestamp")
                )
            )
        )
        .withColumn(
            "delivery_performance",
            F.when(
                F.col("delivery_days").isNull(),
                "unknown"
            )
            .when(
                F.col("delivery_days") < 0,
                "invalid"
            )
            .when(
                F.col("order_estimated_delivery_date").isNotNull()
                & (
                    F.to_date("order_delivered_customer_date")
                    > F.to_date("order_estimated_delivery_date")
                ),
                "late"
            )
            .otherwise("on_time")
        )
    )

    fact_orders = order_metrics.select(
        "order_id",
        "customer_id",
        F.date_format(
            "order_purchase_timestamp",
            "yyyyMMdd"
        ).cast("integer").alias("date_key"),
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
        "review_count"
    )

    # Left join preserves all valid Silver order items.
    fact_order_items = (
        items.alias("i")
        .join(
            orders.select(
                "order_id",
                "customer_id",
                "order_purchase_timestamp"
            ).alias("o"),
            F.col("i.order_id") == F.col("o.order_id"),
            "left"
        )
        .select(
            F.col("i.order_id"),
            F.col("i.order_item_id"),
            F.col("o.customer_id"),
            F.col("i.product_id"),
            F.col("i.seller_id"),
            F.date_format(
                F.col("o.order_purchase_timestamp"),
                "yyyyMMdd"
            ).cast("integer").alias("date_key"),
            F.col("i.price"),
            F.col("i.freight_value"),
            (
                F.col("i.price") + F.col("i.freight_value")
            ).alias("item_total_value")
        )
    )

    return {
        "fact_orders": fact_orders,
        "fact_order_items": fact_order_items
    }


# =========================================================
# DATA QUALITY VALIDATION
# =========================================================

def run_quality_checks(silver, gold):

    print("[6/6] Running data-quality checks...")

    fact_orders = gold["fact_orders"]
    fact_items = gold["fact_order_items"]

    customers = silver["customers"]
    products = silver["products"]
    sellers = silver["sellers"]
    orders = silver["orders"]

    # Foreign-key checks using left anti joins.
    missing_order_customers = (
        fact_orders
        .select("customer_id")
        .filter(F.col("customer_id").isNotNull())
        .join(
            customers.select("customer_id"),
            "customer_id",
            "left_anti"
        )
        .count()
    )

    missing_item_orders = (
        fact_items
        .select("order_id")
        .join(
            orders.select("order_id"),
            "order_id",
            "left_anti"
        )
        .count()
    )

    missing_item_products = (
        fact_items
        .select("product_id")
        .filter(F.col("product_id").isNotNull())
        .join(
            products.select("product_id"),
            "product_id",
            "left_anti"
        )
        .count()
    )

    missing_item_sellers = (
        fact_items
        .select("seller_id")
        .filter(F.col("seller_id").isNotNull())
        .join(
            sellers.select("seller_id"),
            "seller_id",
            "left_anti"
        )
        .count()
    )

    # Unique-key and numeric checks.
    duplicate_order_ids = duplicate_count(
        fact_orders,
        ["order_id"]
    )

    duplicate_item_keys = duplicate_count(
        fact_items,
        ["order_id", "order_item_id"]
    )

    invalid_review_scores = (
        silver["order_reviews"]
        .filter(
            F.col("review_score").isNull()
            | ~F.col("review_score").between(1, 5)
        )
        .count()
    )

    invalid_item_prices = (
        fact_items
        .filter(
            F.col("price").isNull()
            | (F.col("price") < 0)
            | F.col("freight_value").isNull()
            | (F.col("freight_value") < 0)
        )
        .count()
    )

    invalid_payment_values = (
        silver["order_payments"]
        .filter(
            F.col("payment_value").isNull()
            | (F.col("payment_value") < 0)
        )
        .count()
    )

    negative_delivery_days = (
        fact_orders
        .filter(F.col("delivery_days") < 0)
        .count()
    )

    missing_customer_ids = (
        fact_orders
        .filter(F.col("customer_id").isNull())
        .count()
    )

    missing_product_ids = (
        fact_items
        .filter(F.col("product_id").isNull())
        .count()
    )

    missing_seller_ids = (
        fact_items
        .filter(F.col("seller_id").isNull())
        .count()
    )

    # Fact and dimension key checks.
    duplicate_customer_keys = duplicate_count(
        gold["dim_customers"],
        ["customer_id"]
    )

    duplicate_product_keys = duplicate_count(
        gold["dim_products"],
        ["product_id"]
    )

    duplicate_seller_keys = duplicate_count(
        gold["dim_sellers"],
        ["seller_id"]
    )

    quality = {
        "duplicate_order_ids": duplicate_order_ids,
        "duplicate_order_item_keys": duplicate_item_keys,
        "duplicate_customer_dimension_keys": duplicate_customer_keys,
        "duplicate_product_dimension_keys": duplicate_product_keys,
        "duplicate_seller_dimension_keys": duplicate_seller_keys,
        "orders_with_missing_customer_references": missing_order_customers,
        "items_with_missing_order_references": missing_item_orders,
        "items_with_missing_product_references": missing_item_products,
        "items_with_missing_seller_references": missing_item_sellers,
        "orders_with_null_customer_ids": missing_customer_ids,
        "items_with_null_product_ids": missing_product_ids,
        "items_with_null_seller_ids": missing_seller_ids,
        "invalid_review_scores": invalid_review_scores,
        "invalid_item_prices_or_freight": invalid_item_prices,
        "invalid_payment_values": invalid_payment_values,
        "negative_delivery_days": negative_delivery_days
    }

    critical_checks = [
        "duplicate_order_ids",
        "duplicate_order_item_keys",
        "duplicate_customer_dimension_keys",
        "duplicate_product_dimension_keys",
        "duplicate_seller_dimension_keys",
        "orders_with_missing_customer_references",
        "items_with_missing_order_references",
        "items_with_missing_product_references",
        "items_with_missing_seller_references"
    ]

    quality_passed = all(
        quality[name] == 0
        for name in critical_checks
    )

    return {
        "quality": quality,
        "quality_passed": quality_passed,
        "critical_checks": critical_checks
    }


# =========================================================
# MAIN PIPELINE
# =========================================================

def run_pipeline():

    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    persisted_frames = []

    try:
        start_time = datetime.now(timezone.utc)

        print("\n========================================")
        print(" RETAILPULSE BATCH LAKEHOUSE PIPELINE")
        print("========================================")

        silver, review_stats = build_silver(spark)

        dimensions = build_dimensions(silver)
        facts = build_facts(silver)

        gold = {
            **dimensions,
            **facts
        }

        GOLD.mkdir(parents=True, exist_ok=True)

        for name, df in gold.items():
            save_table(
                df,
                GOLD / name
            )

        quality_result = run_quality_checks(
            silver,
            gold
        )

        # Collect final table counts.
        silver_counts = {
            name: count_rows(df)
            for name, df in silver.items()
        }

        gold_counts = {
            name: count_rows(df)
            for name, df in gold.items()
        }

        end_time = datetime.now(timezone.utc)

        REPORTS.mkdir(parents=True, exist_ok=True)

        report = {
            "pipeline": "RetailPulse Batch Lakehouse",
            "status": (
                "success"
                if quality_result["quality_passed"]
                else "quality_failed"
            ),
            "started_at": start_time.isoformat(),
            "completed_at": end_time.isoformat(),
            "duration_seconds": round(
                (end_time - start_time).total_seconds(),
                2
            ),
            "silver": silver_counts,
            "gold": gold_counts,
            "review_deduplication": review_stats,
            "quality": quality_result["quality"],
            "quality_passed": quality_result["quality_passed"]
        }

        report_path = (
            REPORTS / "batch_quality_report.json"
        )

        temporary_path = report_path.with_suffix(".tmp")

        with open(
            temporary_path,
            "w",
            encoding="utf-8"
        ) as file:
            json.dump(
                report,
                file,
                indent=4,
                default=str
            )

        temporary_path.replace(report_path)

        # Print results.
        print("\n========================================")
        print(" RETAILPULSE PIPELINE SUMMARY")
        print("========================================")

        print("\nSILVER TABLES")

        for name, count in silver_counts.items():
            print(f"{name}: {count:,} rows")

        print("\nGOLD TABLES")

        for name, count in gold_counts.items():
            print(f"{name}: {count:,} rows")

        print("\nREVIEW DEDUPLICATION")

        for name, value in review_stats.items():
            print(f"{name}: {value:,}")

        print("\nDATA QUALITY")

        for name, value in quality_result["quality"].items():
            status = "PASS" if value == 0 else "CHECK"
            print(f"{name}: {value:,} [{status}]")

        print(
            "\nOverall quality:",
            "PASSED" if quality_result["quality_passed"]
            else "FAILED"
        )

        print(f"\nReport saved: {report_path}")

        if not quality_result["quality_passed"]:
            raise RuntimeError(
                "Critical data-quality checks failed. "
                "Review the quality report before using Gold data."
            )

        print("\nBatch lakehouse pipeline completed successfully.")

    finally:
        spark.stop()


if __name__ == "__main__":
    run_pipeline()
