import logging
from pathlib import Path

from google.cloud import storage

logger = logging.getLogger(__name__)


def upload_file(
    local_path: str,
    bucket_name: str,
    object_name: str,
    metadata: dict | None = None,
) -> str:
    """Upload a local file to GCS, optionally attaching custom metadata."""
    file_path = Path(local_path)

    if not file_path.is_file():
        raise FileNotFoundError(f"File not found: {file_path}")

    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(object_name)

    if metadata:
        blob.metadata = {str(key): str(value) for key, value in metadata.items()}

    blob.upload_from_filename(
        str(file_path),
        content_type="application/vnd.apache.parquet",
        checksum="auto",
    )

    gcs_uri = f"gs://{bucket_name}/{object_name}"
    logger.info("Uploaded %s to %s", file_path.name, gcs_uri)

    return gcs_uri
