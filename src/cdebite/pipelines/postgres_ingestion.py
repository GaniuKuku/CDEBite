
import logging
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from dotenv import load_dotenv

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


def run_postgres_ingestion() -> dict:
    """Extract PostgreSQL tables, write Parquet, and upload to GCS."""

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

        return summary

    finally:
        conn.close()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    result = run_postgres_ingestion()
    print(result)
