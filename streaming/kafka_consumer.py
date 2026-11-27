
"""
Kafka consumer for RetailPulse.

Consumes order events from Redpanda.
"""

import argparse
import json

from kafka import KafkaConsumer

from config.logging_config import setup_logging

from streaming.config import (
    CONSUMER_GROUP_ID,
    KAFKA_BOOTSTRAP_SERVERS,
    ORDERS_TOPIC,
)

logger = setup_logging("retailpulse.kafka_consumer")


def consume_events(
    limit: int = 10,
    timeout_seconds: int = 30,
) -> int:

    if limit < 1:
        raise ValueError("Message limit must be positive.")

    consumer = KafkaConsumer(
        ORDERS_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        client_id="retailpulse-consumer",
        group_id=CONSUMER_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda value: json.loads(
            value.decode("utf-8")
        ),
        consumer_timeout_ms=timeout_seconds * 1000,
    )

    consumed_count = 0

    try:
        logger.info(
            "Listening on topic: %s",
            ORDERS_TOPIC,
        )

        for message in consumer:

            print(
                json.dumps(
                    message.value,
                    indent=2,
                    ensure_ascii=False,
                )
            )

            consumed_count += 1

            if consumed_count >= limit:
                break

        logger.info(
            "Total events consumed: %s",
            consumed_count,
        )

        return consumed_count

    finally:
        consumer.close()


def main():

    parser = argparse.ArgumentParser(
        description="Consume RetailPulse order events."
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=10,
    )

    parser.add_argument(
        "--timeout",
        type=int,
        default=30,
    )

    args = parser.parse_args()

    consume_events(
        limit=args.limit,
        timeout_seconds=args.timeout,
    )


if __name__ == "__main__":
    main()
