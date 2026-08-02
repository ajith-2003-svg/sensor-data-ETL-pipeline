from pathlib import Path

from src.sensor_etl import SensorETL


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

REPORTS_DIRECTORY = (
    PROJECT_ROOT
    / "reports"
)

PROCESSED_DIRECTORY = (
    PROJECT_ROOT
    / "data"
    / "processed"
)


def main() -> None:
    etl = SensorETL(
        machines_file=MACHINES_FILE,
        sensor_readings_file=SENSOR_READINGS_FILE,
        reports_directory=REPORTS_DIRECTORY,
        processed_directory=PROCESSED_DIRECTORY,
        chunk_size=5000,
    )

    etl.run()


if __name__ == "__main__":
    main()