import logging
from collections.abc import Iterator
from pathlib import Path

import boto3

logger = logging.getLogger(__name__)

AWS_REGION = "eu-central-1"

BUCKET_NAME = "cde-capstone-project"

DATASETS = {
    "app_events": "cdebite/app_events/",
    "driver_gps_pings": "cdebite/driver_gps_pings/",
}


def get_s3_client():
    """Create an S3 client using the AWS credential provider chain."""

    session = boto3.Session(region_name=AWS_REGION)
    return session.client("s3")


def list_parquet_objects(
    s3_client,
    bucket_name: str,
    prefix: str,
) -> Iterator[dict]:
    """Discover Parquet objects under an S3 prefix using pagination."""

    paginator = s3_client.get_paginator("list_objects_v2")

    for page in paginator.paginate(
        Bucket=bucket_name,
        Prefix=prefix,
    ):
        for obj in page.get("Contents", []):
            key = obj["Key"]

            if not key.endswith(".parquet"):
                continue

            yield {
                "key": key,
                "size": obj["Size"],
                "last_modified": obj["LastModified"],
                "etag": obj["ETag"],
            }


def download_s3_object(
    s3_client,
    bucket_name: str,
    object_key: str,
    local_path: str,
) -> Path:
    """Download an S3 object to a local file."""

    file_path = Path(local_path)
    file_path.parent.mkdir(parents=True, exist_ok=True)

    s3_client.download_file(
        bucket_name,
        object_key,
        str(file_path),
    )

    logger.info("Downloaded s3://%s/%s", bucket_name, object_key)

    return file_path
