from sqlalchemy import text
from src.models import etl_audit_log, metadata
from src.database import engine,server_engine
from src.config import MYSQL_DATABASE
from datetime import datetime
import pandas as pd



def create_database():
    """
    Create the project database if it does not already exist.
    """

    with server_engine.connect() as connection:

        connection.execute(
            text(
                f"""
                CREATE DATABASE IF NOT EXISTS
                {MYSQL_DATABASE}
                """
            )
        )

        connection.commit()

    print(
        f"Database '{MYSQL_DATABASE}' is ready."
    )

def create_tables() -> None:
    """
    Create all required warehouse tables.
    """
    metadata.create_all(engine)

    print("MySQL warehouse tables are ready.")

def load_dataframe(
    dataframe: pd.DataFrame,
    table_name: str,
) -> None:
    """
    Load a pandas DataFrame into a MySQL table.
    """

    dataframe.to_sql(
        name=table_name,
        con=engine,
        if_exists="append",
        index=False,
        chunksize=5000,
        method="multi",
    )

    print(
        f"{len(dataframe):,} rows loaded into {table_name}"
    )

def truncate_tables():
    """
    Remove all existing warehouse data.
    """

    tables = [
        "fact_sensor_reading",
        "agg_machine_metrics",
        "dim_machine",
    ]

    with engine.begin() as connection:

        connection.execute(
            text(
                "SET FOREIGN_KEY_CHECKS=0"
            )
        )

        for table in tables:

            connection.execute(
                text(
                    f"TRUNCATE TABLE {table}"
                )
            )

        connection.execute(
            text(
                "SET FOREIGN_KEY_CHECKS=1"
            )
        )

    print("Warehouse tables truncated.")

def load_warehouse(
    dim_machine_df,
    fact_sensor_df,
    agg_metrics_df,
):
    """
    Load every warehouse table.
    """

    truncate_tables()

    load_dataframe(
        dim_machine_df,
        "dim_machine",
    )

    load_dataframe(
        fact_sensor_df,
        "fact_sensor_reading",
    )

    load_dataframe(
        agg_metrics_df,
        "agg_machine_metrics",
    )

    print(
        "\nWarehouse loading completed."
    )

def start_audit_run() -> int:
    """
    Create an audit record when the ETL pipeline starts.

    Returns
    -------
    int
        The generated audit run ID.
    """
    start_time = datetime.now()

    with engine.begin() as connection:
        result = connection.execute(
            etl_audit_log.insert().values(
                start_time=start_time,
                end_time=None,
                status="RUNNING",
                machine_rows_extracted=0,
                sensor_rows_extracted=0,
                sensor_rows_transformed=0,
                sensor_rows_loaded=0,
                missing_sensor_values=0,
                duplicate_readings_removed=0,
                orphan_sensor_readings=0,
                out_of_order_readings=0,
                total_anomalies=0,
                error_message=None,
            )
        )

        run_id = result.inserted_primary_key[0]

    print(f"ETL audit run started. Run ID: {run_id}")

    return int(run_id)

def complete_audit_run(
    run_id: int,
    etl_metrics: dict,
) -> None:
    """
    Mark an ETL audit run as successful and save its metrics.
    """
    with engine.begin() as connection:
        connection.execute(
            etl_audit_log.update()
            .where(etl_audit_log.c.run_id == run_id)
            .values(
                end_time=datetime.now(),
                status="SUCCESS",
                machine_rows_extracted=etl_metrics.get(
                    "machine_rows_extracted",
                    0,
                ),
                sensor_rows_extracted=etl_metrics.get(
                    "sensor_rows_extracted",
                    0,
                ),
                sensor_rows_transformed=etl_metrics.get(
                    "sensor_rows_transformed",
                    0,
                ),
                sensor_rows_loaded=etl_metrics.get(
                    "sensor_rows_loaded",
                    0,
                ),
                missing_sensor_values=etl_metrics.get(
                    "missing_sensor_values",
                    0,
                ),
                duplicate_readings_removed=etl_metrics.get(
                    "duplicate_readings_removed",
                    0,
                ),
                orphan_sensor_readings=etl_metrics.get(
                    "orphan_sensor_readings",
                    0,
                ),
                out_of_order_readings=etl_metrics.get(
                    "out_of_order_readings",
                    0,
                ),
                total_anomalies=etl_metrics.get(
                    "total_anomalies",
                    0,
                ),
                error_message=None,
            )
        )

    print(
        f"ETL audit run {run_id} marked as SUCCESS."
    )

def fail_audit_run(
    run_id: int,
    etl_metrics: dict,
    error_message: str,
) -> None:
    """
    Mark an ETL audit run as failed and save the error details.
    """
    with engine.begin() as connection:
        connection.execute(
            etl_audit_log.update()
            .where(etl_audit_log.c.run_id == run_id)
            .values(
                end_time=datetime.now(),
                status="FAILED",
                machine_rows_extracted=etl_metrics.get(
                    "machine_rows_extracted",
                    0,
                ),
                sensor_rows_extracted=etl_metrics.get(
                    "sensor_rows_extracted",
                    0,
                ),
                sensor_rows_transformed=etl_metrics.get(
                    "sensor_rows_transformed",
                    0,
                ),
                sensor_rows_loaded=etl_metrics.get(
                    "sensor_rows_loaded",
                    0,
                ),
                missing_sensor_values=etl_metrics.get(
                    "missing_sensor_values",
                    0,
                ),
                duplicate_readings_removed=etl_metrics.get(
                    "duplicate_readings_removed",
                    0,
                ),
                orphan_sensor_readings=etl_metrics.get(
                    "orphan_sensor_readings",
                    0,
                ),
                out_of_order_readings=etl_metrics.get(
                    "out_of_order_readings",
                    0,
                ),
                total_anomalies=etl_metrics.get(
                    "total_anomalies",
                    0,
                ),
                error_message=error_message[:5000],
            )
        )

    print(
        f"ETL audit run {run_id} marked as FAILED."
    )