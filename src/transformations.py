import numpy as np
import pandas as pd


def clean_machine_data(
    machines_df: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Clean the machine dimension.

    Invalid machine IDs and duplicate machine IDs are rejected.

    The first occurrence of each machine ID is retained.
    """
    working_df = machines_df.copy()

    rejected_parts = []

    invalid_id_mask = working_df["machine_id"].isna()

    if invalid_id_mask.any():
        invalid_rows = working_df.loc[
            invalid_id_mask
        ].copy()

        invalid_rows["rejection_reason"] = (
            "INVALID_MACHINE_ID"
        )

        rejected_parts.append(invalid_rows)

    valid_df = working_df.loc[
        ~invalid_id_mask
    ].copy()

    duplicate_mask = valid_df.duplicated(
        subset=["machine_id"],
        keep="first",
    )

    if duplicate_mask.any():
        duplicate_rows = valid_df.loc[
            duplicate_mask
        ].copy()

        duplicate_rows["rejection_reason"] = (
            "DUPLICATE_MACHINE_ID"
        )

        rejected_parts.append(duplicate_rows)

    clean_df = valid_df.loc[
        ~duplicate_mask
    ].copy()

    clean_df["machine_id"] = (
        clean_df["machine_id"]
        .astype("int64")
    )

    if rejected_parts:
        rejected_df = pd.concat(
            rejected_parts,
            ignore_index=True,
        )
    else:
        rejected_df = pd.DataFrame(
            columns=[
                *working_df.columns,
                "rejection_reason",
            ]
        )

    return clean_df, rejected_df


def reject_invalid_sensor_rows(
    sensor_df: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Reject rows that cannot be processed safely.

    Rejected conditions:
    - missing reading ID
    - missing machine ID
    - missing sensor type
    - invalid timestamp
    """
    working_df = sensor_df.copy()

    reason_conditions = [
        (
            working_df["reading_id"].isna(),
            "INVALID_READING_ID",
        ),
        (
            working_df["machine_id"].isna(),
            "INVALID_MACHINE_ID",
        ),
        (
            working_df["sensor_type"].isna()
            | working_df["sensor_type"].eq(""),
            "MISSING_SENSOR_TYPE",
        ),
        (
            working_df["timestamp"].isna(),
            "INVALID_TIMESTAMP",
        ),
    ]

    working_df["rejection_reason"] = pd.NA

    for condition, reason in reason_conditions:
        working_df.loc[
            condition
            & working_df["rejection_reason"].isna(),
            "rejection_reason",
        ] = reason

    rejected_mask = (
        working_df["rejection_reason"].notna()
    )

    rejected_df = working_df.loc[
        rejected_mask
    ].copy()

    valid_df = working_df.loc[
        ~rejected_mask
    ].copy()

    valid_df = valid_df.drop(
        columns=["rejection_reason"]
    )

    return valid_df, rejected_df


def reject_orphan_readings(
    sensor_df: pd.DataFrame,
    valid_machine_ids: set[int],
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Reject sensor readings whose machine ID is not present
    in the clean machine dimension.
    """
    working_df = sensor_df.copy()

    orphan_mask = ~working_df[
        "machine_id"
    ].isin(valid_machine_ids)

    rejected_df = working_df.loc[
        orphan_mask
    ].copy()

    rejected_df["rejection_reason"] = (
        "ORPHAN_MACHINE"
    )

    valid_df = working_df.loc[
        ~orphan_mask
    ].copy()

    return valid_df, rejected_df


def remove_duplicate_readings(
    sensor_df: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Remove duplicate sensor events.

    A duplicate event has the same:
    - machine_id
    - sensor_type
    - timestamp

    The first occurrence is retained.
    """
    working_df = sensor_df.copy()

    duplicate_mask = working_df.duplicated(
        subset=[
            "machine_id",
            "sensor_type",
            "timestamp",
        ],
        keep="first",
    )

    rejected_df = working_df.loc[
        duplicate_mask
    ].copy()

    rejected_df["rejection_reason"] = (
        "DUPLICATE_SENSOR_EVENT"
    )

    clean_df = working_df.loc[
        ~duplicate_mask
    ].copy()

    return clean_df, rejected_df


def handle_missing_sensor_values(
    sensor_df: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Fill missing sensor values.

    Strategy:
    1. Mark originally missing values.
    2. Sort by machine, sensor and timestamp.
    3. Interpolate within each machine and sensor.
    4. Fill remaining missing values using group median.
    5. Reject rows still missing after both methods.
    """
    working_df = sensor_df.copy()

    working_df["was_value_missing"] = (
        working_df["value"].isna()
    )

    working_df["imputation_method"] = pd.NA

    working_df = working_df.sort_values(
        by=[
            "machine_id",
            "sensor_type",
            "timestamp",
        ]
    ).reset_index(drop=True)

    missing_before = working_df["value"].isna()

    working_df["value"] = (
        working_df.groupby(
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

    interpolated_mask = (
        missing_before
        & working_df["value"].notna()
    )

    working_df.loc[
        interpolated_mask,
        "imputation_method",
    ] = "LINEAR_INTERPOLATION"

    missing_after_interpolation = (
        working_df["value"].isna()
    )

    group_medians = (
        working_df.groupby(
            ["machine_id", "sensor_type"]
        )["value"]
        .transform("median")
    )

    working_df["value"] = np.where(
        missing_after_interpolation,
        group_medians,
        working_df["value"],
    )

    median_filled_mask = (
        missing_after_interpolation
        & working_df["value"].notna()
    )

    working_df.loc[
        median_filled_mask,
        "imputation_method",
    ] = "GROUP_MEDIAN"

    still_missing_mask = (
        working_df["value"].isna()
    )

    rejected_df = working_df.loc[
        still_missing_mask
    ].copy()

    rejected_df["rejection_reason"] = (
        "UNRESOLVED_MISSING_VALUE"
    )

    clean_df = working_df.loc[
        ~still_missing_mask
    ].copy()

    clean_df.loc[
        ~clean_df["was_value_missing"],
        "imputation_method",
    ] = "NOT_REQUIRED"

    return clean_df, rejected_df


def prepare_sensor_data_types(
    sensor_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Convert clean sensor columns to final data types.
    """
    clean_df = sensor_df.copy()

    clean_df["reading_id"] = (
        clean_df["reading_id"]
        .astype("int64")
    )

    clean_df["machine_id"] = (
        clean_df["machine_id"]
        .astype("int64")
    )

    clean_df["sensor_type"] = (
        clean_df["sensor_type"]
        .astype("category")
    )

    clean_df["value"] = (
        clean_df["value"]
        .astype("float64")
    )

    return clean_df