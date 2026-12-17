
import logging
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from cdebite.sources.s3 import (
    BUCKET_NAME,
    DATASETS,
    get_s3_client,
    list_parquet_objects,
)
from cdebite.storage.gcs import upload_file

logger = logging.getLogger(__name__)

TARGET_BUCKET = "cdebite-raw-517321"


def object_needs_upload(gcs_bucket, object_name: str, source_obj: dict) -> bool:
    """Check whether the source object differs from its existing GCS copy."""
    blob = gcs_bucket.blob(object_name)

    if not blob.exists():
        return True

    blob.reload()
    metadata = blob.metadata or {}

    unchanged = (
        metadata.get("source_etag") == source_obj["etag"]
        and metadata.get("source_size") == str(source_obj["size"])
    )

    return not unchanged


def run_s3_ingestion() -> None:
    """Copy source Parquet objects from S3 into the GCS raw layer."""
    run_id = uuid4().hex
    loaded_at = datetime.now(timezone.utc).isoformat()

    s3_client = get_s3_client()

    from google.cloud import storage
    gcs_client = storage.Client()
    gcs_bucket = gcs_client.bucket(TARGET_BUCKET)

    uploaded = 0
    skipped = 0
    failed = []

    logger.info("Starting S3 ingestion. Run ID: %s", run_id)

    with tempfile.TemporaryDirectory(prefix="cdebite_s3_") as temp_dir:
        for dataset, prefix in DATASETS.items():
            logger.info("Discovering objects for dataset: %s", dataset)

            objects = list(
                list_parquet_objects(s3_client, BUCKET_NAME, prefix)
            )

            logger.info("Discovered %s objects for %s", len(objects), dataset)

            for source_obj in objects:
                source_key = source_obj["key"]
                target_object = f"s3/{source_key}"

                try:
                    if not object_needs_upload(
                        gcs_bucket, target_object, source_obj
                    ):
                        skipped += 1
                        logger.info("Skipping unchanged object: %s", source_key)
                        continue

                    local_path = Path(temp_dir) / source_key
                    local_path.parent.mkdir(parents=True, exist_ok=True)

                    s3_client.download_file(
                        BUCKET_NAME,
                        source_key,
                        str(local_path),
                    )

                    metadata = {
                        "source_system": "aws_s3",
                        "source_bucket": BUCKET_NAME,
                        "source_key": source_key,
                        "source_etag": source_obj["etag"],
                        "source_size": source_obj["size"],
                        "source_last_modified": source_obj[
                            "last_modified"
                        ].isoformat(),
                        "loaded_at": loaded_at,
                        "extraction_run_id": run_id,
                    }

                    upload_file(
                        local_path=str(local_path),
                        bucket_name=TARGET_BUCKET,
                        object_name=target_object,
                        metadata=metadata,
                    )

                    uploaded += 1
                    logger.info("Copied %s", source_key)

                except Exception:
                    logger.exception(
                        "Failed to ingest S3 object: %s", source_key
                    )
                    failed.append(source_key)

    logger.info(
        "S3 ingestion completed. Uploaded: %s, skipped: %s, failed: %s",
        uploaded,
        skipped,
        len(failed),
    )

    if failed:
        raise RuntimeError(
            f"S3 ingestion failed for {len(failed)} objects: {failed}"
        )


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    run_s3_ingestion()
