
"""
RetailPulse PostgreSQL connection management.
"""

import logging
import psycopg

from config.settings import (
    POSTGRES_HOST,
    POSTGRES_PORT,
    POSTGRES_DB,
    POSTGRES_USER,
    POSTGRES_PASSWORD,
)

logger = logging.getLogger(__name__)


def get_connection():
    """Create and return a PostgreSQL connection."""

    try:
        connection = psycopg.connect(
            host=POSTGRES_HOST,
            port=POSTGRES_PORT,
            dbname=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD,
            connect_timeout=5,
        )

        return connection

    except psycopg.Error:
        logger.exception("PostgreSQL connection failed.")
        raise


def test_connection():
    """Verify PostgreSQL connectivity."""

    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT version();")
            version = cursor.fetchone()[0]

    print("PostgreSQL connection successful.")
    print(version)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    test_connection()
