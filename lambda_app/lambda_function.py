import json
import os
from io import StringIO
from urllib.parse import unquote_plus

import boto3

from lambda_transformations import (
    add_anomaly_flags,
    add_rolling_metrics,
    build_aggregate_metrics,
    clean_machine_data,
    clean_sensor_data,
    read_csv_bytes,
)


s3_client = boto3.client("s3")

PROCESSED_BUCKET_NAME = os.getenv(
    "PROCESSED_BUCKET_NAME"
)

MACHINES_OBJECT_KEY = os.getenv(
    "MACHINES_OBJECT_KEY",
    "incoming/machines.csv",
)

if not PROCESSED_BUCKET_NAME:
    raise ValueError(
        "PROCESSED_BUCKET_NAME environment variable is missing."
    )

def dataframe_to_csv_bytes(dataframe) -> bytes:
    """
    Convert a DataFrame into CSV bytes for S3 upload.
    """
    csv_buffer = StringIO()

    dataframe.to_csv(
        csv_buffer,
        index=False,
    )

    return csv_buffer.getvalue().encode("utf-8")


def upload_dataframe(
    dataframe,
    bucket_name: str,
    object_key: str,
) -> None:
    """
    Upload a DataFrame as a CSV object.
    """
    s3_client.put_object(
        Bucket=bucket_name,
        Key=object_key,
        Body=dataframe_to_csv_bytes(dataframe),
        ContentType="text/csv",
    )


def lambda_handler(event, context):
    """
    Process a sensor readings file uploaded to the raw bucket.
    """
    record = event["Records"][0]

    raw_bucket_name = (
        record["s3"]["bucket"]["name"]
    )

    uploaded_object_key = unquote_plus(
        record["s3"]["object"]["key"]
    )

    if not uploaded_object_key.endswith(
        "sensor_readings.csv"
    ):
        return {
            "statusCode": 200,
            "body": json.dumps(
                {
                    "message": (
                        "Object ignored because it is not "
                        "sensor_readings.csv"
                    ),
                    "object_key": uploaded_object_key,
                }
            ),
        }

    machines_response = s3_client.get_object(
        Bucket=raw_bucket_name,
        Key=MACHINES_OBJECT_KEY,
    )

    sensor_response = s3_client.get_object(
        Bucket=raw_bucket_name,
        Key=uploaded_object_key,
    )

    machines_bytes = (
        machines_response["Body"].read()
    )

    sensor_bytes = (
        sensor_response["Body"].read()
    )

    machines_df = read_csv_bytes(
        machines_bytes
    )

    sensor_df = read_csv_bytes(
        sensor_bytes
    )

    clean_machines_df = clean_machine_data(
        machines_df
    )

    valid_machine_ids = set(
        clean_machines_df["machine_id"]
    )

    (
        clean_sensor_df,
        rejected_sensor_df,
    ) = clean_sensor_data(
        sensor_df=sensor_df,
        valid_machine_ids=valid_machine_ids,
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

    upload_dataframe(
        dataframe=clean_machines_df,
        bucket_name=PROCESSED_BUCKET_NAME,
        object_key="lambda-output/dim_machine.csv",
    )

    upload_dataframe(
        dataframe=clean_sensor_df,
        bucket_name=PROCESSED_BUCKET_NAME,
        object_key=(
            "lambda-output/fact_sensor_reading.csv"
        ),
    )

    upload_dataframe(
        dataframe=aggregate_df,
        bucket_name=PROCESSED_BUCKET_NAME,
        object_key=(
            "lambda-output/agg_machine_metrics.csv"
        ),
    )

    upload_dataframe(
        dataframe=rejected_sensor_df,
        bucket_name=PROCESSED_BUCKET_NAME,
        object_key=(
            "lambda-output/rejected_sensor_readings.csv"
        ),
    )

    return {
        "statusCode": 200,
        "body": json.dumps(
            {
                "message": (
                    "Sensor ETL processing completed"
                ),
                "source_bucket": raw_bucket_name,
                "source_object": uploaded_object_key,
                "clean_rows": len(clean_sensor_df),
                "rejected_rows": len(
                    rejected_sensor_df
                ),
                "aggregate_rows": len(aggregate_df),
            }
        ),
    }