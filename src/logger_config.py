import logging
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent

LOG_DIRECTORY = PROJECT_ROOT / "logs"
LOG_FILE = LOG_DIRECTORY / "sensor_etl.log"


def configure_logger(
    logger_name: str = "sensor_etl",
) -> logging.Logger:
    """
    Configure and return the project logger.

    Logs are written to:
    - the terminal
    - logs/sensor_etl.log
    """
    LOG_DIRECTORY.mkdir(
        parents=True,
        exist_ok=True,
    )

    logger = logging.getLogger(logger_name)

    logger.setLevel(logging.INFO)

    if logger.handlers:
        return logger

    log_format = logging.Formatter(
        "%(asctime)s | "
        "%(levelname)s | "
        "%(name)s | "
        "%(message)s"
    )

    console_handler = logging.StreamHandler()

    console_handler.setLevel(logging.INFO)

    console_handler.setFormatter(
        log_format
    )

    file_handler = logging.FileHandler(
        LOG_FILE,
        mode="a",
        encoding="utf-8",
    )

    file_handler.setLevel(logging.INFO)

    file_handler.setFormatter(
        log_format
    )

    logger.addHandler(
        console_handler
    )

    logger.addHandler(
        file_handler
    )

    return logger