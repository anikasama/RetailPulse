
"""
Historical order event generator for RetailPulse.

Replays Olist orders as simulated real-time events.
"""

import argparse
import logging
import time

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from config.logging_config import setup_logging
from config.settings import RAW_DATA_DIR

from ingestion.kafka_producer import RetailPulseProducer

from streaming.config import (
    DEFAULT_EVENT_DELAY,
    DEFAULT_EVENT_LIMIT,
)

logger = setup_logging("retailpulse.event_generator")


def normalize_value(value):
    """Convert Pandas values into JSON-compatible values."""

    if pd.isna(value):
        return None

    return str(value)


def generate_order_event(row: dict) -> dict:
    """Convert one historical order into a streaming event."""

    order_id = str(row["order_id"])

    return {
        "event_id": f"olist-order-{order_id}",
        "event_type": "order_record",
        "order_id": order_id,
        "customer_id": normalize_value(row["customer_id"]),
        "order_status": normalize_value(row["order_status"]),
        "order_purchase_timestamp": normalize_value(
            row["order_purchase_timestamp"]
        ),
        "order_approved_at": normalize_value(
            row["order_approved_at"]
        ),
        "order_delivered_carrier_date": normalize_value(
            row["order_delivered_carrier_date"]
        ),
        "order_delivered_customer_date": normalize_value(
            row["order_delivered_customer_date"]
        ),
        "order_estimated_delivery_date": normalize_value(
            row["order_estimated_delivery_date"]
        ),
        "simulated_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "source": "olist_historical_replay",
    }


def replay_orders(
    source_file: Path,
    limit: int = DEFAULT_EVENT_LIMIT,
    delay: float = DEFAULT_EVENT_DELAY,
) -> int:

    if not source_file.exists():
        raise FileNotFoundError(
            f"Orders CSV not found: {source_file}"
        )

    if limit < 1:
        raise ValueError("Event limit must be positive.")

    if delay < 0:
        raise ValueError("Delay cannot be negative.")

    producer = RetailPulseProducer()
    published_count = 0

    try:
        for chunk in pd.read_csv(
            source_file,
            dtype="string",
            chunksize=5000,
        ):

            for row in chunk.to_dict(orient="records"):

                event = generate_order_event(row)

                producer.publish_event(event)
                published_count += 1

                if published_count % 100 == 0:
                    logger.info(
                        "Published %s simulated events.",
                        published_count,
                    )

                if delay:
                    time.sleep(delay)

                if published_count >= limit:
                    break

            if published_count >= limit:
                break

        producer.flush()

        logger.info(
            "Replay completed. Total events: %s",
            published_count,
        )

        return published_count

    finally:
        producer.close()


def main():

    parser = argparse.ArgumentParser(
        description="Replay Olist orders to Redpanda."
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=DEFAULT_EVENT_LIMIT,
    )

    parser.add_argument(
        "--delay",
        type=float,
        default=DEFAULT_EVENT_DELAY,
    )

    parser.add_argument(
        "--source",
        type=Path,
        default=RAW_DATA_DIR / "olist_orders_dataset.csv",
    )

    args = parser.parse_args()

    replay_orders(
        source_file=args.source,
        limit=args.limit,
        delay=args.delay,
    )


if __name__ == "__main__":
    main()
