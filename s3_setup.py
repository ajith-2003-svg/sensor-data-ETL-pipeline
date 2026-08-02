from pathlib import Path

from src.config import RAW_BUCKET_NAME
from src.s3_manager import (
    create_project_buckets,
    upload_file,
)


PROJECT_ROOT = Path(__file__).resolve().parent

MACHINES_FILE = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "machines.csv"
)

SENSOR_READINGS_FILE = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "sensor_readings.csv"
)


def main() -> None:
    create_project_buckets()

    upload_file(
        local_file=MACHINES_FILE,
        bucket_name=RAW_BUCKET_NAME,
        object_name="incoming/machines.csv",
    )

    upload_file(
        local_file=SENSOR_READINGS_FILE,
        bucket_name=RAW_BUCKET_NAME,
        object_name="incoming/sensor_readings.csv",
    )


if __name__ == "__main__":
    main()