"""
Centralized logging configuration for RetailPulse.
"""

import logging
from logging.handlers import RotatingFileHandler

from config.settings import LOG_DIR, LOG_FILE, LOG_LEVEL


def setup_logging(
    logger_name: str = "retailpulse",
    level: str | None = None,
) -> logging.Logger:
    """
    Configure console and rotating file logging.

    Logs are written to logs/retailpulse.log.
    Log files rotate after reaching 5 MB.
    """

    LOG_DIR.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger(logger_name)

    if logger.handlers:
        return logger

    selected_level = (level or LOG_LEVEL).upper()

    numeric_level = getattr(
        logging,
        selected_level,
        logging.INFO
    )

    logger.setLevel(numeric_level)
    logger.propagate = False

    formatter = logging.Formatter(
        fmt=(
            "%(asctime)s | "
            "%(levelname)s | "
            "%(name)s | "
            "%(message)s"
        ),
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # Console handler
    console_handler = logging.StreamHandler()
    console_handler.setLevel(numeric_level)
    console_handler.setFormatter(formatter)

    # Rotating file handler
    file_handler = RotatingFileHandler(
        filename=LOG_FILE,
        maxBytes=5 * 1024 * 1024,
        backupCount=3,
        encoding="utf-8",
    )

    file_handler.setLevel(numeric_level)
    file_handler.setFormatter(formatter)

    logger.addHandler(console_handler)
    logger.addHandler(file_handler)

    return logger


if __name__ == "__main__":
    logger = setup_logging()

    logger.info("RetailPulse logging initialized.")
    logger.warning("This is a logging verification message.")