from pathlib import Path

import boto3
from botocore.exceptions import ClientError

from src.config import (
    AWS_REGION,
    RAW_BUCKET_NAME,
    PROCESSED_BUCKET_NAME,
)

s3_client = boto3.client(
    "s3",
    region_name=AWS_REGION,
)

def create_bucket(bucket_name: str) -> None:
    """
    Create an S3 bucket if it doesn't already exist.
    """
    try:
        s3_client.head_bucket(Bucket=bucket_name)
        print(f"Bucket '{bucket_name}' already exists.")

    except ClientError:
        if AWS_REGION == "us-east-1":
            s3_client.create_bucket(
                Bucket=bucket_name
            )
        else:
            s3_client.create_bucket(
                Bucket=bucket_name,
                CreateBucketConfiguration={
                    "LocationConstraint": AWS_REGION
                },
            )

        print(f"Bucket '{bucket_name}' created.")

def create_project_buckets() -> None:
    """
    Create both project buckets.
    """
    create_bucket(RAW_BUCKET_NAME)
    create_bucket(PROCESSED_BUCKET_NAME)

def upload_file(
    local_file: str | Path,
    bucket_name: str,
    object_name: str,
) -> None:
    """
    Upload one local file to S3.
    """
    file_path = Path(local_file)

    if not file_path.exists():
        raise FileNotFoundError(
            f"Local file was not found: {file_path}"
        )

    if not file_path.is_file():
        raise ValueError(
            f"Path is not a file: {file_path}"
        )

    try:
        s3_client.upload_file(
            Filename=str(file_path),
            Bucket=bucket_name,
            Key=object_name,
        )

        print(
            f"Uploaded {file_path.name} to "
            f"s3://{bucket_name}/{object_name}"
        )

    except ClientError as error:
        raise RuntimeError(
            f"Failed to upload {file_path.name}: "
            f"{error}"
        ) from error

def upload_directory(
    directory: str | Path,
    bucket_name: str,
    prefix: str = "",
) -> None:
    """
    Upload all files from a local directory to S3.

    The relative folder structure is preserved.
    """
    directory_path = Path(directory)

    if not directory_path.exists():
        raise FileNotFoundError(
            f"Directory was not found: {directory_path}"
        )

    if not directory_path.is_dir():
        raise ValueError(
            f"Path is not a directory: {directory_path}"
        )

    uploaded_file_count = 0

    for file_path in directory_path.rglob("*"):
        if not file_path.is_file():
            continue

        relative_path = file_path.relative_to(
            directory_path
        )

        object_name = relative_path.as_posix()

        if prefix:
            object_name = (
                f"{prefix.rstrip('/')}/{object_name}"
            )

        upload_file(
            local_file=file_path,
            bucket_name=bucket_name,
            object_name=object_name,
        )

        uploaded_file_count += 1

    print(
        f"{uploaded_file_count} files uploaded "
        f"from {directory_path}"
    )

def upload_pipeline_outputs(
    processed_directory: str | Path,
    reports_directory: str | Path,
) -> None:
    """
    Upload processed datasets and ETL reports
    to the processed-data S3 bucket.
    """
    print("\nStarting processed-data S3 upload...")

    upload_directory(
        directory=processed_directory,
        bucket_name=PROCESSED_BUCKET_NAME,
        prefix="processed",
    )

    upload_directory(
        directory=reports_directory,
        bucket_name=PROCESSED_BUCKET_NAME,
        prefix="reports",
    )

    print("Processed-data S3 upload completed.")