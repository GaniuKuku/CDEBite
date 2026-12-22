import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from dotenv import load_dotenv
from google.cloud import storage

from cdebite.sources.postgres import (
    TABLES,
    SOURCE_SCHEMA,
    extract_table,
    get_connection,
)
from cdebite.storage.parquet import (
    build_arrow_schema,
    write_parquet,
)
from cdebite.storage.gcs import upload_file


BUCKET_NAME = "cdebite-raw-517321"

logger = logging.getLogger(__name__)


def publish_manifest(
    run_id: str,
    load_date: str,
    completed_at: str,
    successful_tables: dict,
) -> None:
    """Publish immutable and latest pointers for a completed snapshot."""

    manifest = {
        "status": "completed",
        "source": "postgres",
        "schema": SOURCE_SCHEMA,
        "run_id": run_id,
        "load_date": load_date,
        "completed_at": completed_at,
        "expected_tables": TABLES,
        "successful_tables": successful_tables,
    }

    client = storage.Client()
    bucket = client.bucket(BUCKET_NAME)

    manifest_json = json.dumps(manifest, indent=2)

    immutable_path = (
        f"postgres/{SOURCE_SCHEMA}/_manifests/"
        f"load_date={load_date}/run_id={run_id}/manifest.json"
    )

    immutable_blob = bucket.blob(immutable_path)
    immutable_blob.upload_from_string(
        manifest_json,
        content_type="application/json",
    )

    latest_blob = bucket.blob(
        f"postgres/{SOURCE_SCHEMA}/_manifests/latest.json"
    )
    latest_blob.upload_from_string(
        manifest_json,
        content_type="application/json",
    )

    logger.info(
        "Published completed PostgreSQL manifest: gs://%s/%s",
        BUCKET_NAME,
        immutable_path,
    )


def run_postgres_ingestion() -> dict:
    """Extract PostgreSQL tables and publish a manifest after full success."""

    load_dotenv(Path(".env"), override=True)

    run_id = uuid4().hex
    load_date = datetime.now(timezone.utc).date().isoformat()

    summary = {
        "run_id": run_id,
        "successful_tables": {},
        "failed_tables": {},
    }

    conn = get_connection()

    try:
        for table_name in TABLES:
            local_path = None

            try:
                arrow_schema = build_arrow_schema(
                    conn=conn,
                    table_name=table_name,
                    schema_name=SOURCE_SCHEMA,
                )

                batches = extract_table(
                    conn=conn,
                    table_name=table_name,
                    schema_name=SOURCE_SCHEMA,
                )

                result = write_parquet(
                    batches=batches,
                    table_name=table_name,
                    arrow_schema=arrow_schema,
                    output_dir="data/raw",
                    run_id=run_id,
                )

                conn.commit()

                local_path = Path(result["path"])

                object_name = (
                    f"postgres/{SOURCE_SCHEMA}/{table_name}/"
                    f"load_date={load_date}/"
                    f"run_id={run_id}/data.parquet"
                )

                gcs_uri = upload_file(
                    local_path=str(local_path),
                    bucket_name=BUCKET_NAME,
                    object_name=object_name,
                )

                summary["successful_tables"][table_name] = {
                    "rows": result["rows"],
                    "gcs_uri": gcs_uri,
                }

                logger.info(
                    "Completed ingestion for %s: %s rows",
                    table_name,
                    result["rows"],
                )

            except Exception as exc:
                conn.rollback()

                summary["failed_tables"][table_name] = str(exc)

                logger.exception(
                    "Ingestion failed for table %s",
                    table_name,
                )

            finally:
                if local_path is not None:
                    local_path.unlink(missing_ok=True)

        if summary["failed_tables"]:
            raise RuntimeError(
                "PostgreSQL ingestion completed with failures: "
                f"{summary['failed_tables']}"
            )

        if set(summary["successful_tables"]) != set(TABLES):
            raise RuntimeError(
                "Cannot publish manifest: not all expected tables "
                "were successfully extracted."
            )

        completed_at = datetime.now(timezone.utc).isoformat()

        publish_manifest(
            run_id=run_id,
            load_date=load_date,
            completed_at=completed_at,
            successful_tables=summary["successful_tables"],
        )

        summary["status"] = "completed"
        summary["completed_at"] = completed_at

        return summary

    finally:
        conn.close()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    result = run_postgres_ingestion()
    print(json.dumps(result, indent=2))
