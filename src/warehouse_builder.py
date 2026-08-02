import pandas as pd


def build_dim_machine(
    machines_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Build the machine dimension table.

    One row represents one machine.
    """
    required_columns = {
        "machine_id",
        "machine_name",
        "location",
        "machine_type",
    }

    missing_columns = (
        required_columns - set(machines_df.columns)
    )

    if missing_columns:
        raise ValueError(
            "Missing machine dimension columns: "
            + ", ".join(sorted(missing_columns))
        )

    dim_machine_df = machines_df[
        [
            "machine_id",
            "machine_name",
            "location",
            "machine_type",
        ]
    ].copy()

    dim_machine_df = dim_machine_df.drop_duplicates(
        subset=["machine_id"],
        keep="first",
    )

    dim_machine_df = dim_machine_df.sort_values(
        "machine_id"
    ).reset_index(drop=True)

    return dim_machine_df


def build_fact_sensor_reading(
    sensor_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Build the sensor reading fact table.

    One row represents one sensor reading event.
    """
    required_columns = {
        "reading_id",
        "machine_id",
        "sensor_type",
        "timestamp",
        "value",
        "rolling_avg_5",
        "rolling_avg_15",
        "rolling_avg_60",
        "rolling_std_5",
        "rolling_std_15",
        "rolling_std_60",
        "threshold_anomaly",
        "statistical_anomaly",
        "is_anomaly",
        "anomaly_type",
    }

    missing_columns = (
        required_columns - set(sensor_df.columns)
    )

    if missing_columns:
        raise ValueError(
            "Missing fact table columns: "
            + ", ".join(sorted(missing_columns))
        )

    fact_df = sensor_df.copy()

    fact_df["reading_date"] = (
        fact_df["timestamp"].dt.date
    )

    fact_df["reading_hour"] = (
        fact_df["timestamp"].dt.floor("h")
    )

    selected_columns = [
        "reading_id",
        "machine_id",
        "sensor_type",
        "timestamp",
        "reading_date",
        "reading_hour",
        "value",
        "was_value_missing",
        "imputation_method",
        "rolling_avg_5",
        "rolling_avg_15",
        "rolling_avg_60",
        "rolling_std_5",
        "rolling_std_15",
        "rolling_std_60",
        "threshold_min",
        "threshold_max",
        "threshold_anomaly",
        "statistical_anomaly",
        "z_score",
        "is_anomaly",
        "anomaly_type",
    ]

    fact_df = fact_df[
        selected_columns
    ].copy()

    fact_df = fact_df.sort_values(
        [
            "machine_id",
            "sensor_type",
            "timestamp",
        ]
    ).reset_index(drop=True)

    return fact_df


def build_machine_metrics(
    fact_df: pd.DataFrame,
    period: str = "hourly",
) -> pd.DataFrame:
    """
    Build aggregated machine metrics.

    Supported periods:
    - hourly
    - daily
    """
    if period not in {"hourly", "daily"}:
        raise ValueError(
            "period must be either 'hourly' or 'daily'"
        )

    if period == "hourly":
        period_column = "reading_hour"
    else:
        period_column = "reading_date"

    required_columns = {
        "machine_id",
        "sensor_type",
        period_column,
        "value",
        "is_anomaly",
        "was_value_missing",
    }

    missing_columns = (
        required_columns - set(fact_df.columns)
    )

    if missing_columns:
        raise ValueError(
            "Missing aggregation columns: "
            + ", ".join(sorted(missing_columns))
        )

    metrics_df = (
        fact_df.groupby(
            [
                "machine_id",
                "sensor_type",
                period_column,
            ],
            observed=True,
        )
        .agg(
            average_sensor_value=("value", "mean"),
            minimum_sensor_value=("value", "min"),
            maximum_sensor_value=("value", "max"),
            reading_count=("reading_id", "count"),
            anomaly_count=("is_anomaly", "sum"),
            missing_value_count=("was_value_missing", "sum"),
        )
        .reset_index()
    )

    metrics_df["metric_period"] = period

    metrics_df["anomaly_rate"] = (
        metrics_df["anomaly_count"]
        / metrics_df["reading_count"]
    )

    metrics_df["missing_value_rate"] = (
        metrics_df["missing_value_count"]
        / metrics_df["reading_count"]
    )

    metrics_df["maintenance_required"] = (
        metrics_df["anomaly_rate"] >= 0.10
    )

    metrics_df = metrics_df.rename(
        columns={
            period_column: "period_start",
        }
    )

    selected_columns = [
        "machine_id",
        "sensor_type",
        "metric_period",
        "period_start",
        "average_sensor_value",
        "minimum_sensor_value",
        "maximum_sensor_value",
        "reading_count",
        "anomaly_count",
        "missing_value_count",
        "anomaly_rate",
        "missing_value_rate",
        "maintenance_required",
    ]

    return metrics_df[selected_columns]