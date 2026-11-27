"""
Central configuration for RetailPulse.

Loads environment variables from the project root .env file.
All project paths are resolved relative to the project root.
"""

import os
from pathlib import Path

from dotenv import load_dotenv


# --------------------------------------------------
# PROJECT ROOT
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

load_dotenv(PROJECT_ROOT / ".env")


# --------------------------------------------------
# APPLICATION SETTINGS
# --------------------------------------------------

APP_NAME = os.getenv("APP_NAME", "RetailPulse")
APP_ENV = os.getenv("APP_ENV", "development")
APP_DEBUG = os.getenv("APP_DEBUG", "false").lower() == "true"
APP_TIMEZONE = os.getenv("APP_TIMEZONE", "UTC")


# --------------------------------------------------
# PATH CONFIGURATION
# --------------------------------------------------

def resolve_project_path(environment_variable: str, default: str) -> Path:
    """Resolve a configured path relative to the project root."""

    configured_path = Path(os.getenv(environment_variable, default))

    if configured_path.is_absolute():
        return configured_path

    return PROJECT_ROOT / configured_path


DATA_DIR = resolve_project_path("DATA_DIR", "data")

RAW_DATA_DIR = resolve_project_path(
    "RAW_DATA_DIR", "data/raw"
)

BRONZE_DATA_DIR = resolve_project_path(
    "BRONZE_DATA_DIR", "data/bronze"
)

SILVER_DATA_DIR = resolve_project_path(
    "SILVER_DATA_DIR", "data/silver"
)

GOLD_DATA_DIR = resolve_project_path(
    "GOLD_DATA_DIR", "data/gold"
)

SAMPLE_DATA_DIR = resolve_project_path(
    "SAMPLE_DATA_DIR", "data/sample"
)

LOG_DIR = resolve_project_path("LOG_DIR", "logs")

CHECKPOINT_DIR = resolve_project_path(
    "STREAMING_CHECKPOINT_DIR", "data/checkpoints"
)

QUALITY_REPORT_DIR = resolve_project_path(
    "DATA_QUALITY_REPORT_DIR", "data/quality_reports"
)


# --------------------------------------------------
# POSTGRESQL SETTINGS
# --------------------------------------------------

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "retailpulse")
POSTGRES_USER = os.getenv("POSTGRES_USER", "retailpulse")

POSTGRES_PASSWORD = os.getenv(
    "POSTGRES_PASSWORD",
    "retailpulse_local_dev"
)

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    (
        f"postgresql://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
        f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
    )
)


# --------------------------------------------------
# KAFKA / REDPANDA SETTINGS
# --------------------------------------------------

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:19092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "retailpulse.orders"
)

KAFKA_CONSUMER_GROUP = os.getenv(
    "KAFKA_CONSUMER_GROUP",
    "retailpulse-consumer"
)

KAFKA_AUTO_OFFSET_RESET = os.getenv(
    "KAFKA_AUTO_OFFSET_RESET",
    "earliest"
)


# --------------------------------------------------
# MINIO SETTINGS
# --------------------------------------------------

MINIO_ENDPOINT = os.getenv(
    "MINIO_ENDPOINT",
    "localhost:9000"
)

MINIO_ACCESS_KEY = os.getenv(
    "MINIO_ACCESS_KEY",
    "retailpulse_admin"
)

MINIO_SECRET_KEY = os.getenv(
    "MINIO_SECRET_KEY",
    "retailpulse_local_storage_key_2026"
)

MINIO_SECURE = os.getenv(
    "MINIO_SECURE",
    "false"
).lower() == "true"

MINIO_BUCKET_BRONZE = os.getenv(
    "MINIO_BUCKET_BRONZE",
    "retailpulse-bronze"
)

MINIO_BUCKET_SILVER = os.getenv(
    "MINIO_BUCKET_SILVER",
    "retailpulse-silver"
)

MINIO_BUCKET_GOLD = os.getenv(
    "MINIO_BUCKET_GOLD",
    "retailpulse-gold"
)


# --------------------------------------------------
# STREAMING SETTINGS
# --------------------------------------------------

EVENT_BATCH_SIZE = int(
    os.getenv("EVENT_BATCH_SIZE", "100")
)

EVENT_DELAY_SECONDS = float(
    os.getenv("EVENT_DELAY_SECONDS", "1")
)


# --------------------------------------------------
# SPARK SETTINGS
# --------------------------------------------------

SPARK_MASTER = os.getenv("SPARK_MASTER", "local[2]")

SPARK_DRIVER_MEMORY = os.getenv(
    "SPARK_DRIVER_MEMORY", "1g"
)

SPARK_EXECUTOR_MEMORY = os.getenv(
    "SPARK_EXECUTOR_MEMORY", "1g"
)

SPARK_SHUFFLE_PARTITIONS = int(
    os.getenv("SPARK_SHUFFLE_PARTITIONS", "4")
)


# --------------------------------------------------
# DATA QUALITY SETTINGS
# --------------------------------------------------

DATA_QUALITY_FAILURE_THRESHOLD = float(
    os.getenv("DATA_QUALITY_FAILURE_THRESHOLD", "0.05")
)


# --------------------------------------------------
# LOGGING SETTINGS
# --------------------------------------------------

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

LOG_FILE = resolve_project_path(
    "LOG_FILE", "logs/retailpulse.log"
)


# --------------------------------------------------
# DIRECTORY INITIALIZATION
# --------------------------------------------------

def create_project_directories() -> None:
    """
    Create required local directories.

    Existing data is never deleted or overwritten.
    """

    directories = [
        RAW_DATA_DIR,
        BRONZE_DATA_DIR,
        SILVER_DATA_DIR,
        GOLD_DATA_DIR,
        SAMPLE_DATA_DIR,
        LOG_DIR,
        CHECKPOINT_DIR,
        QUALITY_REPORT_DIR,
    ]

    for directory in directories:
        directory.mkdir(parents=True, exist_ok=True)


# --------------------------------------------------
# CONFIGURATION VALIDATION
# --------------------------------------------------

def validate_settings() -> None:
    """Validate essential configuration values."""

    if not 1 <= EVENT_BATCH_SIZE <= 10000:
        raise ValueError("EVENT_BATCH_SIZE must be between 1 and 10000.")

    if EVENT_DELAY_SECONDS < 0:
        raise ValueError("EVENT_DELAY_SECONDS cannot be negative.")

    if SPARK_SHUFFLE_PARTITIONS < 1:
        raise ValueError("SPARK_SHUFFLE_PARTITIONS must be positive.")

    if not 0 <= DATA_QUALITY_FAILURE_THRESHOLD <= 1:
        raise ValueError(
            "DATA_QUALITY_FAILURE_THRESHOLD must be between 0 and 1."
        )

    if not KAFKA_BOOTSTRAP_SERVERS:
        raise ValueError("KAFKA_BOOTSTRAP_SERVERS cannot be empty.")

    if not MINIO_ENDPOINT:
        raise ValueError("MINIO_ENDPOINT cannot be empty.")


if __name__ == "__main__":
    validate_settings()
    create_project_directories()

    print(f"{APP_NAME} configuration loaded successfully.")
    print(f"Project root: {PROJECT_ROOT}")
    print(f"Raw data directory: {RAW_DATA_DIR}")