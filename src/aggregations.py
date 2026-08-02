import pandas as pd


def calculate_rolling_averages(
    sensor_df: pd.DataFrame,
    windows: tuple[int, ...] = (5, 15, 60),
) -> pd.DataFrame:
    """
    Calculate rolling averages and rolling standard deviations
    for each machine and sensor type.

    The DataFrame must already be cleaned and sorted by timestamp.
    """
    working_df = sensor_df.copy()

    working_df = working_df.sort_values(
        by=[
            "machine_id",
            "sensor_type",
            "timestamp",
        ]
    ).reset_index(drop=True)

    grouped_values = working_df.groupby(
        ["machine_id", "sensor_type"],
        observed=True,
    )["value"]

    for window in windows:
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