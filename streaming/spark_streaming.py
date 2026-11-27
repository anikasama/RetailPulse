
"""
RetailPulse - Spark Structured Streaming
Reads order events from Redpanda and stores them in Bronze Parquet.
"""

import argparse
import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType

from streaming.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    ORDERS_TOPIC,
)

logger = logging.getLogger("retailpulse.spark_streaming")

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

OUTPUT_DIR = os.path.join(
    PROJECT_ROOT, "data", "bronze", "streaming_orders"
)

# Separate checkpoint for the Parquet sink.
# Do not reuse the earlier console-sink checkpoint.
CHECKPOINT_DIR = os.path.join(
    PROJECT_ROOT, "data", "checkpoints", "bronze_orders"
)

KAFKA_CONNECTOR = (
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.3"
)

ORDER_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("order_status", StringType(), True),
    StructField("order_purchase_timestamp", StringType(), True),
    StructField("order_approved_at", StringType(), True),
    StructField("order_delivered_carrier_date", StringType(), True),
    StructField("order_delivered_customer_date", StringType(), True),
    StructField("order_estimated_delivery_date", StringType(), True),
    StructField("simulated_at", StringType(), True),
    StructField("source", StringType(), True),
])


def create_spark_session():
    """Create a resource-conscious local Spark session."""

    return (
        SparkSession.builder
        .master("local[2]")
        .appName("RetailPulse-Kafka-Streaming")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.jars.packages", KAFKA_CONNECTOR)
        .getOrCreate()
    )


def start_streaming(starting_offsets="earliest"):
    """Read Kafka events and persist parsed records as Parquet."""

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    os.makedirs(CHECKPOINT_DIR, exist_ok=True)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    logger.info("Starting RetailPulse Bronze streaming pipeline")
    logger.info("Kafka broker: %s", KAFKA_BOOTSTRAP_SERVERS)
    logger.info("Kafka topic: %s", ORDERS_TOPIC)
    logger.info("Bronze output: %s", OUTPUT_DIR)

    try:
        kafka_stream = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", ORDERS_TOPIC)
            .option("startingOffsets", starting_offsets)
            .option("failOnDataLoss", "false")
            .load()
        )

        parsed_stream = (
            kafka_stream
            .select(
                from_json(
                    col("value").cast("string"),
                    ORDER_SCHEMA,
                ).alias("event")
            )
            .select("event.*")
        )

        query = (
            parsed_stream.writeStream
            .format("parquet")
            .outputMode("append")
            .option("path", OUTPUT_DIR)
            .option("checkpointLocation", CHECKPOINT_DIR)
            .trigger(processingTime="5 seconds")
            .start()
        )

        logger.info("Spark is writing streaming events to Bronze Parquet.")
        logger.info("Press CTRL+C to stop the pipeline.")

        query.awaitTermination()

    except KeyboardInterrupt:
        logger.info("Stopping streaming pipeline...")

    finally:
        spark.stop()
        logger.info("Spark session stopped.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="RetailPulse Bronze Streaming Pipeline"
    )

    parser.add_argument(
        "--starting-offsets",
        choices=["earliest", "latest"],
        default="earliest",
    )

    args = parser.parse_args()

    start_streaming(args.starting_offsets)
