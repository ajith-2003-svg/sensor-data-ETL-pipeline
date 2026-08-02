import numpy as np
import pandas as pd


SENSOR_THRESHOLDS = {
    "Temperature": {
        "min": 10.0,
        "max": 85.0,
    },
    "Vibration": {
        "min": 10.0,
        "max": 70.0,
    },
    "Pressure": {
        "min": 15.0,
        "max": 90.0,
    },
    "Humidity": {
        "min": 10.0,
        "max": 80.0,
    },
}


def detect_threshold_anomalies(
    sensor_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Detect values outside the allowed range for each sensor type.
    """
    working_df = sensor_df.copy()

    working_df["threshold_min"] = (
        working_df["sensor_type"]
        .astype("string")
        .map(
            {
                sensor_type: limits["min"]
                for sensor_type, limits
                in SENSOR_THRESHOLDS.items()
            }
        )
    )

    working_df["threshold_max"] = (
        working_df["sensor_type"]
        .astype("string")
        .map(
            {
                sensor_type: limits["max"]
                for sensor_type, limits
                in SENSOR_THRESHOLDS.items()
            }
        )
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

    return working_df


def detect_statistical_anomalies(
    sensor_df: pd.DataFrame,
    rolling_window: int = 15,
    standard_deviation_limit: float = 3.0,
) -> pd.DataFrame:
    """
    Detect readings more than the configured number of standard
    deviations away from the rolling average.
    """
    working_df = sensor_df.copy()

    rolling_average_column = (
        f"rolling_avg_{rolling_window}"
    )

    rolling_std_column = (
        f"rolling_std_{rolling_window}"
    )

    required_columns = {
        rolling_average_column,
        rolling_std_column,
    }

    missing_columns = (
        required_columns
        - set(working_df.columns)
    )

    if missing_columns:
        raise ValueError(
            "Missing rolling metric columns: "
            + ", ".join(sorted(missing_columns))
        )

    valid_std_mask = (
        working_df[rolling_std_column].notna()
        & working_df[rolling_std_column].gt(0)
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
                rolling_average_column,
            ]
        )
        /
        working_df.loc[
            valid_std_mask,
            rolling_std_column,
        ]
    )

    working_df["statistical_anomaly"] = (
        working_df["z_score"]
        .abs()
        .gt(standard_deviation_limit)
        .fillna(False)
    )

    return working_df


def create_final_anomaly_flag(
    sensor_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Create the final anomaly flag and anomaly type.
    """
    working_df = sensor_df.copy()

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

    choices = [
        "BOTH",
        "THRESHOLD",
        "STATISTICAL",
    ]

    working_df["anomaly_type"] = np.select(
        conditions,
        choices,
        default="NONE",
    )

    return working_df


def detect_anomalies(
    sensor_df: pd.DataFrame,
    rolling_window: int = 15,
    standard_deviation_limit: float = 3.0,
) -> pd.DataFrame:
    """
    Run all anomaly detection methods.
    """
    working_df = detect_threshold_anomalies(
        sensor_df
    )

    working_df = detect_statistical_anomalies(
        sensor_df=working_df,
        rolling_window=rolling_window,
        standard_deviation_limit=standard_deviation_limit,
    )

    working_df = create_final_anomaly_flag(
        working_df
    )

    return working_df