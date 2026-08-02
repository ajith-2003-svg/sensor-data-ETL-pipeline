from io import BytesIO

import numpy as np
import pandas as pd


SENSOR_THRESHOLDS = {
    "Temperature": {"min": 10.0, "max": 85.0},
    "Vibration": {"min": 10.0, "max": 70.0},
    "Pressure": {"min": 15.0, "max": 90.0},
    "Humidity": {"min": 10.0, "max": 80.0},
}


def read_csv_bytes(file_bytes: bytes) -> pd.DataFrame:
    """
    Convert CSV bytes downloaded from S3 into a DataFrame.
    """
    return pd.read_csv(BytesIO(file_bytes))


def clean_machine_data(
    machines_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Remove invalid and duplicate machine records.
    """
    working_df = machines_df.copy()

    working_df["machine_id"] = pd.to_numeric(
        working_df["machine_id"],
        errors="coerce",
    )

    working_df = working_df.dropna(
        subset=["machine_id"]
    )

    working_df = working_df.drop_duplicates(
        subset=["machine_id"],
        keep="first",
    )

    working_df["machine_id"] = (
        working_df["machine_id"].astype("int64")
    )

    return working_df


def clean_sensor_data(
    sensor_df: pd.DataFrame,
    valid_machine_ids: set[int],
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Validate, clean and split sensor readings into valid
    and rejected datasets.
    """
    working_df = sensor_df.copy()

    working_df["reading_id"] = pd.to_numeric(
        working_df["reading_id"],
        errors="coerce",
    )

    working_df["machine_id"] = pd.to_numeric(
        working_df["machine_id"],
        errors="coerce",
    )

    working_df["timestamp"] = pd.to_datetime(
        working_df["timestamp"],
        errors="coerce",
    )

    working_df["value"] = pd.to_numeric(
        working_df["value"],
        errors="coerce",
    )

    working_df["sensor_type"] = (
        working_df["sensor_type"]
        .astype("string")
        .str.strip()
    )

    working_df["rejection_reason"] = pd.NA

    working_df.loc[
        working_df["reading_id"].isna(),
        "rejection_reason",
    ] = "INVALID_READING_ID"

    working_df.loc[
        working_df["machine_id"].isna()
        & working_df["rejection_reason"].isna(),
        "rejection_reason",
    ] = "INVALID_MACHINE_ID"

    working_df.loc[
        working_df["timestamp"].isna()
        & working_df["rejection_reason"].isna(),
        "rejection_reason",
    ] = "INVALID_TIMESTAMP"

    working_df.loc[
        (
            working_df["sensor_type"].isna()
            | working_df["sensor_type"].eq("")
        )
        & working_df["rejection_reason"].isna(),
        "rejection_reason",
    ] = "MISSING_SENSOR_TYPE"

    working_df.loc[
        ~working_df["machine_id"].isin(
            valid_machine_ids
        )
        & working_df["rejection_reason"].isna(),
        "rejection_reason",
    ] = "ORPHAN_MACHINE"

    invalid_rows = working_df[
        working_df["rejection_reason"].notna()
    ].copy()

    valid_df = working_df[
        working_df["rejection_reason"].isna()
    ].copy()

    valid_df = valid_df.drop(
        columns=["rejection_reason"]
    )

    duplicate_mask = valid_df.duplicated(
        subset=[
            "machine_id",
            "sensor_type",
            "timestamp",
        ],
        keep="first",
    )

    duplicate_rows = valid_df[
        duplicate_mask
    ].copy()

    duplicate_rows["rejection_reason"] = (
        "DUPLICATE_SENSOR_EVENT"
    )

    valid_df = valid_df[
        ~duplicate_mask
    ].copy()

    valid_df["was_value_missing"] = (
        valid_df["value"].isna()
    )

    valid_df = valid_df.sort_values(
        [
            "machine_id",
            "sensor_type",
            "timestamp",
        ]
    ).reset_index(drop=True)

    valid_df["value"] = (
        valid_df.groupby(
            ["machine_id", "sensor_type"],
            group_keys=False,
        )["value"]
        .transform(
            lambda series: series.interpolate(
                method="linear",
                limit_direction="both",
            )
        )
    )

    unresolved_mask = valid_df["value"].isna()

    unresolved_rows = valid_df[
        unresolved_mask
    ].copy()

    unresolved_rows["rejection_reason"] = (
        "UNRESOLVED_MISSING_VALUE"
    )

    valid_df = valid_df[
        ~unresolved_mask
    ].copy()

    rejected_df = pd.concat(
        [
            invalid_rows,
            duplicate_rows,
            unresolved_rows,
        ],
        ignore_index=True,
    )

    valid_df["reading_id"] = (
        valid_df["reading_id"].astype("int64")
    )

    valid_df["machine_id"] = (
        valid_df["machine_id"].astype("int64")
    )

    return valid_df, rejected_df


def add_rolling_metrics(
    sensor_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Add rolling averages and rolling standard deviations.
    """
    working_df = sensor_df.copy()

    grouped_values = working_df.groupby(
        ["machine_id", "sensor_type"]
    )["value"]

    for window in (5, 15, 60):
        working_df[f"rolling_avg_{window}"] = (
            grouped_values.transform(
                lambda series: series.rolling(
                    window=window,
                    min_periods=1,
                ).mean()
            )
        )

        working_df[f"rolling_std_{window}"] = (
            grouped_values.transform(
                lambda series: series.rolling(
                    window=window,
                    min_periods=2,
                ).std()
            )
        )

    return working_df


def add_anomaly_flags(
    sensor_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Add threshold and statistical anomaly columns.
    """
    working_df = sensor_df.copy()

    minimum_thresholds = {
        sensor: limits["min"]
        for sensor, limits in SENSOR_THRESHOLDS.items()
    }

    maximum_thresholds = {
        sensor: limits["max"]
        for sensor, limits in SENSOR_THRESHOLDS.items()
    }

    sensor_names = working_df[
        "sensor_type"
    ].astype("string")

    working_df["threshold_min"] = (
        sensor_names.map(minimum_thresholds)
    )

    working_df["threshold_max"] = (
        sensor_names.map(maximum_thresholds)
    )

    working_df["threshold_anomaly"] = (
        (
            working_df["value"]
            < working_df["threshold_min"]
        )
        |
        (
            working_df["value"]
            > working_df["threshold_max"]
        )
    )

    valid_std_mask = (
        working_df["rolling_std_15"].notna()
        & working_df["rolling_std_15"].gt(0)
    )

    working_df["z_score"] = np.nan

    working_df.loc[
        valid_std_mask,
        "z_score",
    ] = (
        (
            working_df.loc[
                valid_std_mask,
                "value",
            ]
            - working_df.loc[
                valid_std_mask,
                "rolling_avg_15",
            ]
        )
        / working_df.loc[
            valid_std_mask,
            "rolling_std_15",
        ]
    )

    working_df["statistical_anomaly"] = (
        working_df["z_score"]
        .abs()
        .gt(3.0)
        .fillna(False)
    )

    working_df["is_anomaly"] = (
        working_df["threshold_anomaly"]
        | working_df["statistical_anomaly"]
    )

    conditions = [
        (
            working_df["threshold_anomaly"]
            & working_df["statistical_anomaly"]
        ),
        working_df["threshold_anomaly"],
        working_df["statistical_anomaly"],
    ]

    working_df["anomaly_type"] = np.select(
        conditions,
        [
            "BOTH",
            "THRESHOLD",
            "STATISTICAL",
        ],
        default="NONE",
    )

    return working_df


def build_aggregate_metrics(
    sensor_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Create hourly and daily aggregate metrics.
    """
    working_df = sensor_df.copy()

    working_df["reading_hour"] = (
        working_df["timestamp"].dt.floor("h")
    )

    working_df["reading_date"] = (
        working_df["timestamp"].dt.floor("d")
    )

    hourly_df = (
        working_df.groupby(
            [
                "machine_id",
                "sensor_type",
                "reading_hour",
            ]
        )
        .agg(
            average_sensor_value=("value", "mean"),
            minimum_sensor_value=("value", "min"),
            maximum_sensor_value=("value", "max"),
            reading_count=("reading_id", "count"),
            anomaly_count=("is_anomaly", "sum"),
            missing_value_count=(
                "was_value_missing",
                "sum",
            ),
        )
        .reset_index()
        .rename(
            columns={
                "reading_hour": "period_start"
            }
        )
    )

    hourly_df["metric_period"] = "hourly"

    daily_df = (
        working_df.groupby(
            [
                "machine_id",
                "sensor_type",
                "reading_date",
            ]
        )
        .agg(
            average_sensor_value=("value", "mean"),
            minimum_sensor_value=("value", "min"),
            maximum_sensor_value=("value", "max"),
            reading_count=("reading_id", "count"),
            anomaly_count=("is_anomaly", "sum"),
            missing_value_count=(
                "was_value_missing",
                "sum",
            ),
        )
        .reset_index()
        .rename(
            columns={
                "reading_date": "period_start"
            }
        )
    )

    daily_df["metric_period"] = "daily"

    aggregate_df = pd.concat(
        [hourly_df, daily_df],
        ignore_index=True,
    )

    aggregate_df["anomaly_rate"] = (
        aggregate_df["anomaly_count"]
        / aggregate_df["reading_count"]
    )

    aggregate_df["missing_value_rate"] = (
        aggregate_df["missing_value_count"]
        / aggregate_df["reading_count"]
    )

    aggregate_df["maintenance_required"] = (
        aggregate_df["anomaly_rate"] >= 0.10
    )

    return aggregate_df