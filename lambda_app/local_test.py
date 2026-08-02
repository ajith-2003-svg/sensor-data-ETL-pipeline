from pathlib import Path

from lambda_transformations import (
    add_anomaly_flags,
    add_rolling_metrics,
    build_aggregate_metrics,
    clean_machine_data,
    clean_sensor_data,
    read_csv_bytes,
)


PROJECT_ROOT = (
    Path(__file__).resolve().parent.parent
)

MACHINES_FILE = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "machines.csv"
)

SENSOR_FILE = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "sensor_readings.csv"
)


def main() -> None:
    machines_df = read_csv_bytes(
        MACHINES_FILE.read_bytes()
    )

    sensor_df = read_csv_bytes(
        SENSOR_FILE.read_bytes()
    )

    clean_machines_df = clean_machine_data(
        machines_df
    )

    clean_sensor_df, rejected_df = (
        clean_sensor_data(
            sensor_df,
            set(clean_machines_df["machine_id"]),
        )
    )

    clean_sensor_df = add_rolling_metrics(
        clean_sensor_df
    )

    clean_sensor_df = add_anomaly_flags(
        clean_sensor_df
    )

    aggregate_df = build_aggregate_metrics(
        clean_sensor_df
    )

    print(
        f"Clean machines: "
        f"{len(clean_machines_df):,}"
    )

    print(
        f"Clean sensor readings: "
        f"{len(clean_sensor_df):,}"
    )

    print(
        f"Rejected readings: "
        f"{len(rejected_df):,}"
    )

    print(
        f"Aggregate rows: "
        f"{len(aggregate_df):,}"
    )


if __name__ == "__main__":
    main()