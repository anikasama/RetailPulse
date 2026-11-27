"""
Configuration for RetailPulse streaming components.
"""

KAFKA_BOOTSTRAP_SERVERS = "127.0.0.1:19092"

ORDERS_TOPIC = "retailpulse.orders"

KAFKA_CLIENT_ID = "retailpulse"

CONSUMER_GROUP_ID = "retailpulse-consumer"

DEFAULT_EVENT_LIMIT = 1000

DEFAULT_EVENT_DELAY = 0.05