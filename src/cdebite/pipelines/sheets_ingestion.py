
import logging
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from cdebite.sources.google_sheets import (
    SPREADSHEETS,
    extract_spreadsheet,
    get_sheets_client,
)
from cdebite.storage.gcs import upload_file
from cdebite.storage.parquet import write_sheets_parquet

logger = logging.getLogger(__name__)

TARGET_BUCKET = "cdebite-raw-517321"


def run_sheets_ingestion() -> None:
    """Extract static Google Sheets datasets into the GCS raw layer."""

    run_id = uuid4().hex
    loaded_at = datetime.now(timezone.utc).isoformat()

    sheets_client = get_sheets_client()

    uploaded = 0
    failed = []

    logger.info(
        "Starting Google Sheets ingestion. Run ID: %s",
        run_id,
    )

    with tempfile.TemporaryDirectory(prefix="cdebite_sheets_") as temp_dir:

        for dataset_name, config in SPREADSHEETS.items():
            logger.info("Starting dataset: %s", dataset_name)

            try:
                extracted = extract_spreadsheet(
                    sheets_client,
                    dataset_name,
                    config,
                )

                result = write_sheets_parquet(
                    records=extracted["records"],
                    columns=extracted["columns"],
                    dataset_name=dataset_name,
                    source_tab=extracted["source_tab"],
                    output_dir=temp_dir,
                    run_id=run_id,
                )

                object_name = (
                    f"google_sheets/{dataset_name}/data.parquet"
                )

                metadata = {
                    "source_system": "google_sheets",
                    "source_file": dataset_name,
                    "source_tab": extracted["source_tab"],
                    "loaded_at": loaded_at,
                    "extraction_run_id": run_id,
                    "row_count": result["rows"],
                }

                upload_file(
                    local_path=result["path"],
                    bucket_name=TARGET_BUCKET,
                    object_name=object_name,
                    metadata=metadata,
                )

                uploaded += 1

                logger.info(
                    "Successfully ingested %s: %s rows",
                    dataset_name,
                    result["rows"],
                )

            except Exception:
                logger.exception(
                    "Failed to ingest Google Sheets dataset: %s",
                    dataset_name,
                )
                failed.append(dataset_name)

    logger.info(
        "Google Sheets ingestion completed. "
        "Uploaded: %s, failed: %s",
        uploaded,
        len(failed),
    )

    if failed:
        raise RuntimeError(
            f"Google Sheets ingestion failed for: {failed}"
        )


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    run_sheets_ingestion()
