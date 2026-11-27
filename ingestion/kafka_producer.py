
"""
Kafka producer for RetailPulse.

Publishes JSON order events to Redpanda.
"""

import json
import logging

from kafka import KafkaProducer

from streaming.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CLIENT_ID,
    ORDERS_TOPIC,
)

logger = logging.getLogger("retailpulse.streaming")


class RetailPulseProducer:
    """Publishes order events to the Redpanda broker."""

    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            client_id=f"{KAFKA_CLIENT_ID}-producer",
            key_serializer=lambda key: key.encode("utf-8"),
            value_serializer=lambda value: json.dumps(
                value,
                ensure_ascii=False,
            ).encode("utf-8"),
            acks="all",
            retries=5,
            max_in_flight_requests_per_connection=1,
        )

        logger.info("Connected to Redpanda producer.")

    def publish_event(self, event: dict) -> None:
        """Publish one event using its order ID as the message key."""

        order_id = event.get("order_id")

        if not order_id:
            raise ValueError("Event must contain an order_id.")

        future = self.producer.send(
            ORDERS_TOPIC,
            key=str(order_id),
            value=event,
        )

        metadata = future.get(timeout=30)

        logger.debug(
            "Published event | topic=%s | partition=%s | offset=%s",
            metadata.topic,
            metadata.partition,
            metadata.offset,
        )

    def flush(self) -> None:
        self.producer.flush()

    def close(self) -> None:
        self.producer.flush()
        self.producer.close()

        logger.info("Producer connection closed.")
