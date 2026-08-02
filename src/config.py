import os

from dotenv import load_dotenv


load_dotenv()


# MySQL configuration
MYSQL_HOST = os.getenv("MYSQL_HOST")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", 3306))
MYSQL_USER = os.getenv("MYSQL_USER")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE")


# AWS configuration
AWS_REGION = os.getenv(
    "AWS_REGION",
    "us-east-1",
)

RAW_BUCKET_NAME = os.getenv(
    "RAW_BUCKET_NAME"
)

PROCESSED_BUCKET_NAME = os.getenv(
    "PROCESSED_BUCKET_NAME"
)


# Basic validation
if not MYSQL_HOST:
    raise ValueError(
        "MYSQL_HOST is missing from the .env file."
    )

if not MYSQL_USER:
    raise ValueError(
        "MYSQL_USER is missing from the .env file."
    )

if not MYSQL_PASSWORD:
    raise ValueError(
        "MYSQL_PASSWORD is missing from the .env file."
    )

if not MYSQL_DATABASE:
    raise ValueError(
        "MYSQL_DATABASE is missing from the .env file."
    )

if not RAW_BUCKET_NAME:
    raise ValueError(
        "RAW_BUCKET_NAME is missing from the .env file."
    )

if not PROCESSED_BUCKET_NAME:
    raise ValueError(
        "PROCESSED_BUCKET_NAME is missing from the .env file."
    )