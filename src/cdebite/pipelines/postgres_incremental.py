import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from dotenv import load_dotenv
from google.cloud import storage

from cdebite.sources.postgres import (
    INCREMENTAL_COLUMNS,
    SOURCE_SCHEMA,
    TABLES,
    extract_table_since,
    get_connection,
    get_table_max_watermark,
)
from cdebite.storage.gcs import upload_file
from cdebite.storage.parquet import (
    build_arrow_schema,
    write_parquet,
)
from cdebite.storage.postgres_checkpoint import (
    load_postgres_checkpoint,
)

BUCKET_NAME = "cdebite-raw-517321"
OVERLAP_HOURS = 24

logger = logging.getLogger(__name__)


def publish_incremental_manifest(
    run_id: str,
    load_date: str,
    successful_tables: dict,
    next_watermarks: dict,
    checkpoint_generation: int | None,
) -> str:
    """Publish an immutable manifest and its latest pointer."""

    completed_at = datetime.now(timezone.utc).isoformat()

    manifest = {
        "status": "completed",
        "mode": "incremental",
        "source": "postgres",
        "schema": SOURCE_SCHEMA,
        "run_id": run_id,
        "load_date": load_date,
        "completed_at": completed_at,
        "expected_tables": TABLES,
        "successful_tables": successful_tables,
        "next_watermarks": next_watermarks,
        "checkpoint_generation": checkpoint_generation,
    }

    client = storage.Client()
    bucket = client.bucket(BUCKET_NAME)

    manifest_path = (
        f"postgres/{SOURCE_SCHEMA}/_incremental_manifests/"
        f"load_date={load_date}/run_id={run_id}/manifest.json"
    )

    manifest_blob = bucket.blob(manifest_path)

    manifest_blob.upload_from_string(
        json.dumps(manifest, indent=2),
        content_type="application/json",
        if_generation_match=0,
    )

    latest_blob = bucket.blob(
        f"postgres/{SOURCE_SCHEMA}/"
        "_incremental_manifests/latest.json"
    )

    latest_blob.upload_from_string(
        json.dumps(manifest, indent=2),
        content_type="application/json",
    )

    uri = f"gs://{BUCKET_NAME}/{manifest_path}"

    logger.info("Published incremental manifest: %s", uri)

    return uri


def run_postgres_incremental_ingestion() -> dict:
    """Extract PostgreSQL changes and publish an incremental manifest."""

    load_dotenv(Path(".env"), override=True)

    run_id = uuid4().hex
    load_date = datetime.now(timezone.utc).date().isoformat()

    checkpoint = load_postgres_checkpoint()
    previous_watermarks = checkpoint["watermarks"]

    next_watermarks = {}
    successful_tables = {}
    failed_tables = {}

    conn = get_connection()

    try:
        for table_name in TABLES:
            local_path = None

            try:
                config = INCREMENTAL_COLUMNS[table_name]
                watermark_column = config["watermark"]

                previous_watermark = datetime.fromisoformat(
                    previous_watermarks[table_name]
                )

                lower_bound = previous_watermark - timedelta(
                    hours=OVERLAP_HOURS
                )

                upper_bound = get_table_max_watermark(
                    conn=conn,
                    table_name=table_name,
                    schema_name=SOURCE_SCHEMA,
                )

                if upper_bound is None:
                    next_watermarks[table_name] = (
                        previous_watermark.isoformat()
                    )

                    successful_tables[table_name] = {
                        "rows": 0,
                        "watermark_column": watermark_column,
                        "lower_bound": lower_bound.isoformat(),
                        "upper_bound": None,
                        "gcs_uri": None,
                    }

                    conn.commit()
                    continue

                if upper_bound.tzinfo is None:
                    raise ValueError(
                        f"Naive timestamp returned for {table_name}"
                    )

                next_watermarks[table_name] = max(
                    previous_watermark,
                    upper_bound,
                ).isoformat()

                arrow_schema = build_arrow_schema(
                    conn=conn,
                    table_name=table_name,
                    schema_name=SOURCE_SCHEMA,
                )

                batches = extract_table_since(
                    conn=conn,
                    table_name=table_name,
                    watermark_value=lower_bound,
                    upper_bound=upper_bound,
                    schema_name=SOURCE_SCHEMA,
                )

                result = write_parquet(
                    batches=batches,
                    table_name=table_name,
                    arrow_schema=arrow_schema,
                    output_dir="data/incremental",
                    run_id=run_id,
                )

                local_path = Path(result["path"])

                gcs_uri = None

                if result["rows"] > 0:
                    object_name = (
                        f"postgres/{SOURCE_SCHEMA}/{table_name}/"
                        f"incremental/load_date={load_date}/"
                        f"run_id={run_id}/data.parquet"
                    )

                    gcs_uri = upload_file(
                        local_path=str(local_path),
                        bucket_name=BUCKET_NAME,
                        object_name=object_name,
                    )

                successful_tables[table_name] = {
                    "rows": result["rows"],
                    "watermark_column": watermark_column,
                    "lower_bound": lower_bound.isoformat(),
                    "upper_bound": upper_bound.isoformat(),
                    "gcs_uri": gcs_uri,
                }

                logger.info(
                    "Incremental extraction completed for %s: %s rows",
                    table_name,
                    result["rows"],
                )

                conn.commit()

            except Exception as exc:
                conn.rollback()
                failed_tables[table_name] = str(exc)

                logger.exception(
                    "Incremental extraction failed for %s",
                    table_name,
                )

            finally:
                if local_path is not None:
                    local_path.unlink(missing_ok=True)

        if failed_tables:
            raise RuntimeError(
                "Incremental PostgreSQL extraction failed: "
                f"{failed_tables}"
            )

        if set(successful_tables) != set(TABLES):
            raise RuntimeError(
                "Cannot publish manifest: not all tables completed."
            )

        manifest_uri = publish_incremental_manifest(
            run_id=run_id,
            load_date=load_date,
            successful_tables=successful_tables,
            next_watermarks=next_watermarks,
            checkpoint_generation=checkpoint["generation"],
        )

        return {
            "status": "completed",
            "run_id": run_id,
            "manifest_uri": manifest_uri,
            "successful_tables": successful_tables,
        }

    finally:
        conn.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    result = run_postgres_incremental_ingestion()
    print(result["manifest_uri"])
