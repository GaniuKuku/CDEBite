import logging
from pathlib import Path

from google.cloud import storage

logger = logging.getLogger(__name__)


def upload_file(
    local_path: str,
    bucket_name: str,
    object_name: str,
) -> str:
    """Upload a local file to Google Cloud Storage."""

    file_path = Path(local_path)

    if not file_path.is_file():
        raise FileNotFoundError(f"File not found: {file_path}")

    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(object_name)

    blob.upload_from_filename(
        str(file_path),
        content_type="application/vnd.apache.parquet",
        checksum="auto",
    )

    logger.info(
        "Uploaded %s to gs://%s/%s",
        file_path.name,
        bucket_name,
        object_name,
    )

    return f"gs://{bucket_name}/{object_name}"
