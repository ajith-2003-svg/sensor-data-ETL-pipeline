from src.warehouse_builder import (build_dim_machine,build_fact_sensor_reading,build_machine_metrics,)
from src.anomaly_detection import detect_anomalies
from src.mysql_loader import (
    complete_audit_run,
    fail_audit_run,
    load_warehouse,
    start_audit_run,
)
from src.aggregations import calculate_rolling_averages
import json
from datetime import datetime
from pathlib import Path

import pandas as pd

from src.transformations import (
    clean_machine_data,
    handle_missing_sensor_values,
    prepare_sensor_data_types,
    reject_invalid_sensor_rows,
    reject_orphan_readings,
    remove_duplicate_readings,
)
from src.logger_config import configure_logger
from src.s3_manager import upload_pipeline_outputs

logger = configure_logger()
class SensorETL:
    """
    ETL pipeline for machine metadata and sensor readings.

    Current stages:
    1. Extract source CSV files.
    2. Validate schemas and data types.
    3. Assess data quality.
    4. Generate a data-quality report.
    """

    MACHINE_REQUIRED_COLUMNS = {
        "machine_id",
        "machine_name",
        "location",
        "machine_type",
    }

    SENSOR_REQUIRED_COLUMNS = {
        "reading_id",
        "machine_id",
        "sensor_type",
        "timestamp",
        "value",
    }

    def __init__(
        self,
        machines_file: str | Path,
        sensor_readings_file: str | Path,
        reports_directory: str | Path,
        processed_directory: str | Path,
        chunk_size: int = 5000,
    ) -> None:
        """
        Store source paths and ETL configuration.
        """
        self.machines_file = Path(machines_file)
        self.sensor_readings_file = Path(sensor_readings_file)
        self.reports_directory = Path(reports_directory)
        self.processed_directory = Path(processed_directory)
        self.chunk_size = chunk_size

        self.machines_df: pd.DataFrame | None = None
        self.clean_machines_df: pd.DataFrame | None = None
        self.clean_sensor_readings_df: pd.DataFrame | None = None
        self.rejected_machines_df: pd.DataFrame | None = None
        self.rejected_sensor_readings_df: pd.DataFrame | None = None
        self.sensor_readings_df: pd.DataFrame | None = None
        self.enriched_sensor_readings_df: pd.DataFrame | None = None
        self.dim_machine_df: pd.DataFrame | None = None
        self.fact_sensor_reading_df: pd.DataFrame | None = None
        self.agg_machine_metrics_df: pd.DataFrame | None = None
        self.audit_run_id: int | None = None

        self.etl_metrics = {
            "machine_rows_extracted": 0,
            "sensor_rows_extracted": 0,
            "invalid_machine_ids": 0,
            "invalid_reading_ids": 0,
            "invalid_timestamps": 0,
            "invalid_sensor_values": 0,
            "missing_sensor_values": 0,
            "duplicate_machine_ids": 0,
            "duplicate_reading_ids": 0,
            "duplicate_sensor_events": 0,
            "orphan_sensor_readings": 0,
            "out_of_order_readings": 0,
            "machine_rows_rejected": 0,
            "sensor_rows_rejected": 0,
            "duplicate_readings_removed": 0,
            "missing_values_imputed": 0,
            "sensor_rows_transformed": 0,
            "threshold_anomalies": 0,
            "statistical_anomalies": 0,
            "total_anomalies": 0,
            "dimension_machine_rows": 0,
            "fact_sensor_rows": 0,
            "aggregate_metric_rows": 0,
            "sensor_rows_loaded": 0,
        }

    def validate_file_exists(
        self,
        file_path: Path,
    ) -> None:
        """
        Confirm that an input file exists.
        """
        if not file_path.exists():
            raise FileNotFoundError(
                f"Required file was not found: {file_path}"
            )

        if not file_path.is_file():
            raise ValueError(
                f"The supplied path is not a file: {file_path}"
            )

    def validate_required_columns(
        self,
        dataframe: pd.DataFrame,
        required_columns: set[str],
        dataset_name: str,
    ) -> None:
        """
        Check whether a DataFrame contains all required columns.
        """
        actual_columns = set(dataframe.columns)

        missing_columns = required_columns - actual_columns

        if missing_columns:
            missing_column_list = ", ".join(
                sorted(missing_columns)
            )

            raise ValueError(
                f"{dataset_name} is missing required columns: "
                f"{missing_column_list}"
            )

    def extract_machines(self) -> pd.DataFrame:
        """
        Load machine metadata.
        """
        self.validate_file_exists(self.machines_file)

        machines_df = pd.read_csv(self.machines_file)

        self.validate_required_columns(
            dataframe=machines_df,
            required_columns=self.MACHINE_REQUIRED_COLUMNS,
            dataset_name="machines.csv",
        )

        self.etl_metrics["machine_rows_extracted"] = len(
            machines_df
        )

        return machines_df

    def extract_sensor_readings(self) -> pd.DataFrame:
        """
        Load sensor readings in chunks.
        """
        self.validate_file_exists(
            self.sensor_readings_file
        )

        chunks = []

        chunk_reader = pd.read_csv(
            self.sensor_readings_file,
            chunksize=self.chunk_size,
        )

        for chunk_number, chunk in enumerate(
            chunk_reader,
            start=1,
        ):
            self.validate_required_columns(
                dataframe=chunk,
                required_columns=self.SENSOR_REQUIRED_COLUMNS,
                dataset_name=(
                    f"sensor_readings.csv chunk "
                    f"{chunk_number}"
                ),
            )

            chunks.append(chunk)

            print(
                f"Extracted chunk {chunk_number}: "
                f"{len(chunk):,} rows"
            )

        if not chunks:
            raise ValueError(
                "sensor_readings.csv contains no data."
            )

        sensor_readings_df = pd.concat(
            chunks,
            ignore_index=True,
        )

        self.etl_metrics["sensor_rows_extracted"] = len(
            sensor_readings_df
        )

        return sensor_readings_df

    def extract(self) -> None:
        """
        Extract both source datasets.
        """
        print("\nStarting extract stage...")

        self.machines_df = self.extract_machines()
        self.sensor_readings_df = (
            self.extract_sensor_readings()
        )

        print("Extract stage completed.")

    def validate_machine_data_types(self) -> None:
        """
        Convert machine columns to their intended data types.
        """
        if self.machines_df is None:
            raise RuntimeError(
                "Machine data has not been extracted."
            )

        self.machines_df["machine_id"] = pd.to_numeric(
            self.machines_df["machine_id"],
            errors="coerce",
        )

        self.etl_metrics["invalid_machine_ids"] = int(
            self.machines_df["machine_id"].isna().sum()
        )

        text_columns = [
            "machine_name",
            "location",
            "machine_type",
        ]

        for column in text_columns:
            self.machines_df[column] = (
                self.machines_df[column]
                .astype("string")
                .str.strip()
            )

    def validate_sensor_data_types(self) -> None:
        """
        Convert sensor columns to appropriate data types.
        """
        if self.sensor_readings_df is None:
            raise RuntimeError(
                "Sensor data has not been extracted."
            )

        original_reading_id_missing = (
            self.sensor_readings_df["reading_id"].isna()
        )

        original_value_missing = (
            self.sensor_readings_df["value"].isna()
        )

        self.sensor_readings_df["reading_id"] = (
            pd.to_numeric(
                self.sensor_readings_df["reading_id"],
                errors="coerce",
            )
        )

        self.sensor_readings_df["machine_id"] = (
            pd.to_numeric(
                self.sensor_readings_df["machine_id"],
                errors="coerce",
            )
        )

        self.sensor_readings_df["timestamp"] = (
            pd.to_datetime(
                self.sensor_readings_df["timestamp"],
                errors="coerce",
            )
        )

        self.sensor_readings_df["value"] = pd.to_numeric(
            self.sensor_readings_df["value"],
            errors="coerce",
        )

        self.sensor_readings_df["sensor_type"] = (
            self.sensor_readings_df["sensor_type"]
            .astype("string")
            .str.strip()
        )

        converted_reading_id_missing = (
            self.sensor_readings_df["reading_id"].isna()
        )

        invalid_reading_ids = (
            converted_reading_id_missing
            & ~original_reading_id_missing
        )

        self.etl_metrics["invalid_reading_ids"] = int(
            invalid_reading_ids.sum()
        )

        self.etl_metrics["invalid_timestamps"] = int(
            self.sensor_readings_df[
                "timestamp"
            ].isna().sum()
        )

        converted_value_missing = (
            self.sensor_readings_df["value"].isna()
        )

        invalid_numeric_values = (
            converted_value_missing
            & ~original_value_missing
        )

        self.etl_metrics["invalid_sensor_values"] = int(
            invalid_numeric_values.sum()
        )

        self.etl_metrics["missing_sensor_values"] = int(
            original_value_missing.sum()
        )

    def validate(self) -> None:
        """
        Run schema and data-type validation.
        """
        print("\nStarting validation stage...")

        if (
            self.machines_df is None
            or self.sensor_readings_df is None
        ):
            raise RuntimeError(
                "Run extract() before validate()."
            )

        self.validate_machine_data_types()
        self.validate_sensor_data_types()

        print("Validation stage completed.")

    def detect_duplicate_machine_ids(self) -> None:
        """
        Count duplicate machine IDs.

        keep=False marks every row involved in a duplicate.
        """
        if self.machines_df is None:
            raise RuntimeError(
                "Machine data has not been extracted."
            )

        duplicate_mask = self.machines_df.duplicated(
            subset=["machine_id"],
            keep=False,
        )

        self.etl_metrics["duplicate_machine_ids"] = int(
            duplicate_mask.sum()
        )

    def detect_duplicate_reading_ids(self) -> None:
        """
        Count duplicate reading IDs.
        """
        if self.sensor_readings_df is None:
            raise RuntimeError(
                "Sensor data has not been extracted."
            )

        duplicate_mask = (
            self.sensor_readings_df.duplicated(
                subset=["reading_id"],
                keep=False,
            )
        )

        self.etl_metrics["duplicate_reading_ids"] = int(
            duplicate_mask.sum()
        )

    def detect_duplicate_sensor_events(self) -> None:
        """
        Detect duplicate business events.

        Two rows are considered the same event when they have the same:
        - machine ID
        - sensor type
        - timestamp
        """
        if self.sensor_readings_df is None:
            raise RuntimeError(
                "Sensor data has not been extracted."
            )

        valid_timestamp_rows = (
            self.sensor_readings_df["timestamp"].notna()
        )

        valid_df = self.sensor_readings_df.loc[
            valid_timestamp_rows
        ]

        duplicate_mask = valid_df.duplicated(
            subset=[
                "machine_id",
                "sensor_type",
                "timestamp",
            ],
            keep=False,
        )

        self.etl_metrics["duplicate_sensor_events"] = int(
            duplicate_mask.sum()
        )

    def detect_orphan_sensor_readings(self) -> None:
        """
        Find sensor rows whose machine ID does not exist
        in the machine metadata.
        """
        if (
            self.machines_df is None
            or self.sensor_readings_df is None
        ):
            raise RuntimeError(
                "Both source datasets must be extracted."
            )

        valid_machine_ids = set(
            self.machines_df["machine_id"].dropna()
        )

        orphan_mask = ~self.sensor_readings_df[
            "machine_id"
        ].isin(valid_machine_ids)

        self.etl_metrics["orphan_sensor_readings"] = int(
            orphan_mask.sum()
        )

    def detect_out_of_order_readings(self) -> None:
        """
        Detect timestamps that move backward within the original
        file order for each machine and sensor type.

        The original row order is preserved before grouping.
        """
        if self.sensor_readings_df is None:
            raise RuntimeError(
                "Sensor data has not been extracted."
            )

        working_df = self.sensor_readings_df.copy()

        working_df["_original_row_order"] = range(
            len(working_df)
        )

        valid_df = working_df.dropna(
            subset=[
                "machine_id",
                "sensor_type",
                "timestamp",
            ]
        )

        valid_df = valid_df.sort_values(
            "_original_row_order"
        )

        previous_timestamps = (
            valid_df.groupby(
                ["machine_id", "sensor_type"]
            )["timestamp"]
            .shift(1)
        )

        out_of_order_mask = (
            valid_df["timestamp"]
            < previous_timestamps
        )

        self.etl_metrics["out_of_order_readings"] = int(
            out_of_order_mask.sum()
        )

    def assess_data_quality(self) -> None:
        """
        Run all data-quality checks.
        """
        print("\nStarting data-quality assessment...")

        if (
            self.machines_df is None
            or self.sensor_readings_df is None
        ):
            raise RuntimeError(
                "Run extract() and validate() first."
            )

        self.detect_duplicate_machine_ids()
        self.detect_duplicate_reading_ids()
        self.detect_duplicate_sensor_events()
        self.detect_orphan_sensor_readings()
        self.detect_out_of_order_readings()

        print("Data-quality assessment completed.")

    def transform(self) -> None:
        """
        Clean machine and sensor datasets.

        Valid rows are retained for analytics.
        Invalid rows are stored separately with rejection reasons.
        """
        print("\nStarting transformation stage...")

        if (
                self.machines_df is None
                or self.sensor_readings_df is None
        ):
            raise RuntimeError(
                "Run extract() and validate() before transform()."
            )

        (
            self.clean_machines_df,
            self.rejected_machines_df,
        ) = clean_machine_data(
            self.machines_df
        )

        valid_machine_ids = set(
            self.clean_machines_df["machine_id"]
        )

        (
            working_sensor_df,
            invalid_sensor_rows,
        ) = reject_invalid_sensor_rows(
            self.sensor_readings_df
        )

        (
            working_sensor_df,
            orphan_rows,
        ) = reject_orphan_readings(
            sensor_df=working_sensor_df,
            valid_machine_ids=valid_machine_ids,
        )

        (
            working_sensor_df,
            duplicate_rows,
        ) = remove_duplicate_readings(
            working_sensor_df
        )

        (
            working_sensor_df,
            unresolved_missing_rows,
        ) = handle_missing_sensor_values(
            working_sensor_df
        )

        self.clean_sensor_readings_df = (
            prepare_sensor_data_types(
                working_sensor_df
            )
        )

        rejected_parts = [
            invalid_sensor_rows,
            orphan_rows,
            duplicate_rows,
            unresolved_missing_rows,
        ]

        rejected_parts = [
            dataframe
            for dataframe in rejected_parts
            if not dataframe.empty
        ]

        if rejected_parts:
            self.rejected_sensor_readings_df = (
                pd.concat(
                    rejected_parts,
                    ignore_index=True,
                )
            )
        else:
            self.rejected_sensor_readings_df = (
                pd.DataFrame()
            )

        self.etl_metrics[
            "machine_rows_rejected"
        ] = len(self.rejected_machines_df)

        self.etl_metrics[
            "sensor_rows_rejected"
        ] = len(self.rejected_sensor_readings_df)

        self.etl_metrics[
            "duplicate_readings_removed"
        ] = len(duplicate_rows)

        self.etl_metrics[
            "missing_values_imputed"
        ] = int(
            self.clean_sensor_readings_df[
                "was_value_missing"
            ].sum()
        )

        self.etl_metrics[
            "sensor_rows_transformed"
        ] = len(self.clean_sensor_readings_df)

        print("Transformation stage completed.")

    def calculate_metrics(self) -> None:
        """
        Calculate rolling averages and rolling standard deviations.
        """
        print("\nStarting metric calculation stage...")

        if self.clean_sensor_readings_df is None:
            raise RuntimeError(
                "Run transform() before calculating metrics."
            )

        self.enriched_sensor_readings_df = (
            calculate_rolling_averages(
                sensor_df=self.clean_sensor_readings_df,
                windows=(5, 15, 60),
            )
        )

        print("Metric calculation stage completed.")

    def detect_sensor_anomalies(self) -> None:
        """
        Detect threshold-based and statistical anomalies.
        """
        print("\nStarting anomaly detection stage...")

        if self.enriched_sensor_readings_df is None:
            raise RuntimeError(
                "Run calculate_metrics() before anomaly detection."
            )

        self.enriched_sensor_readings_df = (
            detect_anomalies(
                sensor_df=self.enriched_sensor_readings_df,
                rolling_window=15,
                standard_deviation_limit=3.0,
            )
        )

        self.etl_metrics[
            "threshold_anomalies"
        ] = int(
            self.enriched_sensor_readings_df[
                "threshold_anomaly"
            ].sum()
        )

        self.etl_metrics[
            "statistical_anomalies"
        ] = int(
            self.enriched_sensor_readings_df[
                "statistical_anomaly"
            ].sum()
        )

        self.etl_metrics[
            "total_anomalies"
        ] = int(
            self.enriched_sensor_readings_df[
                "is_anomaly"
            ].sum()
        )

        print("Anomaly detection stage completed.")

    def build_warehouse(self) -> None:
        """
        Build the dimension, fact and aggregate datasets.
        """
        print("\nStarting warehouse build stage...")

        if (
                self.clean_machines_df is None
                or self.enriched_sensor_readings_df is None
        ):
            raise RuntimeError(
                "Run transformation and anomaly detection "
                "before building the warehouse."
            )

        self.dim_machine_df = build_dim_machine(
            self.clean_machines_df
        )

        self.fact_sensor_reading_df = (
            build_fact_sensor_reading(
                self.enriched_sensor_readings_df
            )
        )

        hourly_metrics_df = build_machine_metrics(
            fact_df=self.fact_sensor_reading_df,
            period="hourly",
        )

        daily_metrics_df = build_machine_metrics(
            fact_df=self.fact_sensor_reading_df,
            period="daily",
        )

        self.agg_machine_metrics_df = pd.concat(
            [
                hourly_metrics_df,
                daily_metrics_df,
            ],
            ignore_index=True,
        )

        self.etl_metrics["dimension_machine_rows"] = len(
            self.dim_machine_df
        )

        self.etl_metrics["fact_sensor_rows"] = len(
            self.fact_sensor_reading_df
        )

        self.etl_metrics["aggregate_metric_rows"] = len(
            self.agg_machine_metrics_df
        )

        print("Warehouse build stage completed.")

    def load(self) -> None:
        """
        Load warehouse datasets into MySQL.
        """

        print("\nStarting load stage...")

        if (
                self.dim_machine_df is None
                or self.fact_sensor_reading_df is None
                or self.agg_machine_metrics_df is None
        ):
            raise RuntimeError(
                "Warehouse has not been built."
            )

        load_warehouse(
            self.dim_machine_df,
            self.fact_sensor_reading_df,
            self.agg_machine_metrics_df,
        )

        self.etl_metrics["sensor_rows_loaded"] = len(
            self.fact_sensor_reading_df
        )

        print("Load stage completed.")

    def save_processed_data(self) -> None:
        """
        Save clean and rejected datasets as CSV files.
        """
        if (
                self.clean_machines_df is None
                or self.clean_sensor_readings_df is None
                or self.rejected_machines_df is None
                or self.rejected_sensor_readings_df is None
        ):
            raise RuntimeError(
                "Run transform() before saving processed data."
            )

        self.processed_directory.mkdir(
            parents=True,
            exist_ok=True,
        )

        clean_machines_path = (
                self.processed_directory
                / "clean_machines.csv"
        )

        clean_sensor_path = (
                self.processed_directory
                / "clean_sensor_readings.csv"
        )

        rejected_machines_path = (
                self.processed_directory
                / "rejected_machines.csv"
        )

        rejected_sensor_path = (
                self.processed_directory
                / "rejected_sensor_readings.csv"
        )

        self.clean_machines_df.to_csv(
            clean_machines_path,
            index=False,
        )

        sensor_output_df = (
            self.enriched_sensor_readings_df
            if self.enriched_sensor_readings_df is not None
            else self.clean_sensor_readings_df
        )

        sensor_output_df.to_csv(
            clean_sensor_path,
            index=False,
        )

        self.rejected_machines_df.to_csv(
            rejected_machines_path,
            index=False,
        )

        self.rejected_sensor_readings_df.to_csv(
            rejected_sensor_path,
            index=False,
        )

        print("\nProcessed datasets saved:")
        print(clean_machines_path)
        print(clean_sensor_path)
        print(rejected_machines_path)
        print(rejected_sensor_path)

        if (
                self.dim_machine_df is not None
                and self.fact_sensor_reading_df is not None
                and self.agg_machine_metrics_df is not None
        ):
            dim_machine_path = (
                    self.processed_directory
                    / "dim_machine.csv"
            )

            fact_sensor_path = (
                    self.processed_directory
                    / "fact_sensor_reading.csv"
            )

            aggregate_metrics_path = (
                    self.processed_directory
                    / "agg_machine_metrics.csv"
            )

            self.dim_machine_df.to_csv(
                dim_machine_path,
                index=False,
            )

            self.fact_sensor_reading_df.to_csv(
                fact_sensor_path,
                index=False,
            )

            self.agg_machine_metrics_df.to_csv(
                aggregate_metrics_path,
                index=False,
            )

            print(dim_machine_path)
            print(fact_sensor_path)
            print(aggregate_metrics_path)


    def create_quality_report(self) -> dict:
        """
        Build a dictionary containing ETL metrics.
        """
        report = {
            "report_generated_at": (
                datetime.now().isoformat(
                    timespec="seconds"
                )
            ),
            "source_files": {
                "machines_file": str(
                    self.machines_file
                ),
                "sensor_readings_file": str(
                    self.sensor_readings_file
                ),
            },
            "etl_metrics": self.etl_metrics,
        }

        return report

    def save_quality_report(self) -> None:
        """
        Save the data-quality report as JSON and CSV.
        """
        self.reports_directory.mkdir(
            parents=True,
            exist_ok=True,
        )

        report = self.create_quality_report()

        json_report_path = (
            self.reports_directory
            / "data_quality_report.json"
        )

        csv_report_path = (
            self.reports_directory
            / "data_quality_report.csv"
        )

        with json_report_path.open(
            mode="w",
            encoding="utf-8",
        ) as json_file:
            json.dump(
                report,
                json_file,
                indent=4,
            )

        metrics_df = pd.DataFrame(
            [
                {
                    "metric_name": metric_name,
                    "metric_value": metric_value,
                }
                for metric_name, metric_value
                in self.etl_metrics.items()
            ]
        )

        metrics_df.to_csv(
            csv_report_path,
            index=False,
        )

        print("\nData-quality reports saved:")
        print(json_report_path)
        print(csv_report_path)

    def print_metrics(self) -> None:
        """
        Display ETL metrics in the console.
        """
        print("\nETL metrics")

        for metric_name, metric_value in (
            self.etl_metrics.items()
        ):
            readable_name = metric_name.replace(
                "_",
                " ",
            )

            print(
                f"{readable_name.title()}: "
                f"{metric_value:,}"
            )

    def upload_outputs_to_s3(self) -> None:
        """
        Upload processed datasets and reports to S3.
        """
        upload_pipeline_outputs(
            processed_directory=self.processed_directory,
            reports_directory=self.reports_directory,
        )

    def run(self) -> None:
        """
        Run the complete ETL pipeline and record its audit status.
        """
        logger.info(
            "Sensor ETL pipeline started."
        )

        self.audit_run_id = start_audit_run()

        try:
            self.extract()
            self.validate()
            self.assess_data_quality()
            self.transform()
            self.calculate_metrics()
            self.detect_sensor_anomalies()
            self.build_warehouse()
            self.load()
            self.print_metrics()
            self.save_processed_data()
            self.save_quality_report()
            self.upload_outputs_to_s3()

            complete_audit_run(
                run_id=self.audit_run_id,
                etl_metrics=self.etl_metrics,
            )

            logger.info(
                "Sensor ETL pipeline completed successfully."
            )

        except Exception:
            logger.exception(
                "Sensor ETL pipeline failed."
            )

            fail_audit_run(
                run_id=self.audit_run_id,
                etl_metrics=self.etl_metrics,
                error_message=(
                    "See application logs for the full traceback."
                ),
            )

            raise