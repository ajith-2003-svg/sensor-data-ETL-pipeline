from pathlib import Path
from datetime import datetime, timedelta
import random

import numpy as np
import pandas as pd
from faker import Faker


fake = Faker()

random.seed(42)
np.random.seed(42)
Faker.seed(42)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"

MACHINES_FILE = RAW_DATA_DIR / "machines.csv"
SENSOR_READINGS_FILE = RAW_DATA_DIR / "sensor_readings.csv"


def create_raw_data_directory() -> None:
    RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)


def generate_machines_data(number_of_machines: int = 50) -> pd.DataFrame:
    machines = []
    machine_types = ["CNC", "Lathe", "Press", "Drill"]

    for machine_number in range(1, number_of_machines + 1):
        machine_id = (
            machine_number
            if random.random() > 0.03
            else random.randint(1, 10)
        )

        machines.append(
            {
                "machine_id": machine_id,
                "machine_name": f"Machine_{machine_number}",
                "location": fake.city(),
                "machine_type": random.choice(machine_types),
            }
        )

    return pd.DataFrame(machines)


def generate_sensor_readings_data(
    number_of_readings: int = 20_000,
) -> pd.DataFrame:
    readings = []

    sensor_types = [
        "Temperature",
        "Vibration",
        "Pressure",
        "Humidity",
    ]

    start_time = datetime.now() - timedelta(days=30)

    for reading_number in range(1, number_of_readings + 1):
        machine_id = random.randint(1, 55)
        sensor_type = random.choice(sensor_types)

        timestamp = start_time + timedelta(
            minutes=random.randint(0, 43_200)
        )

        value = round(random.uniform(10, 100), 2)

        if random.random() < 0.05:
            value = None

        if value is not None and random.random() < 0.02:
            value = round(
                value * random.uniform(1.5, 3),
                2,
            )

        if random.random() < 0.01:
            timestamp = "invalid_timestamp"

        reading_id = (
            reading_number
            if random.random() > 0.03
            else random.randint(1, 500)
        )

        readings.append(
            {
                "reading_id": reading_id,
                "machine_id": machine_id,
                "sensor_type": sensor_type,
                "timestamp": timestamp,
                "value": value,
            }
        )

    return pd.DataFrame(readings)


def save_dataframe_to_csv(
    dataframe: pd.DataFrame,
    file_path: Path,
) -> None:
    dataframe.to_csv(file_path, index=False)


def main() -> None:
    create_raw_data_directory()

    machines_df = generate_machines_data()
    sensor_readings_df = generate_sensor_readings_data()

    save_dataframe_to_csv(machines_df, MACHINES_FILE)
    save_dataframe_to_csv(
        sensor_readings_df,
        SENSOR_READINGS_FILE,
    )

    print("Raw sensor data generated successfully.")
    print(f"Machines file: {MACHINES_FILE}")
    print(f"Sensor readings file: {SENSOR_READINGS_FILE}")
    print(f"Machine rows generated: {len(machines_df):,}")
    print(
        f"Sensor reading rows generated: "
        f"{len(sensor_readings_df):,}"
    )


if __name__ == "__main__":
    main()