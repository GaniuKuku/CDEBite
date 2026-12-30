
import json
import logging
import re
from urllib.parse import urlparse

from google.cloud import bigquery, storage

from cdebite.sources.postgres import (
    INCREMENTAL_COLUMNS,
    SOURCE_SCHEMA,
    TABLES,
)
from cdebite.storage.postgres_checkpoint import (
    commit_postgres_checkpoint,
)

GCP_PROJECT = "cdebite-517321"
BQ_LOCATION = "europe-west3"
BQ_RAW_DATASET = "cdebite_raw"
BQ_STAGING_DATASET = "cdebite_stg"
GCS_BUCKET = "cdebite-raw-517321"

MANIFEST_PREFIX = (
    f"postgres/{SOURCE_SCHEMA}/_incremental_manifests/"
)

logger = logging.getLogger(__name__)


def read_incremental_manifest(manifest_uri: str) -> dict:
    """Download and validate an incremental manifest."""

    parsed = urlparse(manifest_uri)

    if parsed.scheme != "gs" or parsed.netloc != GCS_BUCKET:
        raise ValueError(
            "Manifest URI points to an unexpected GCS bucket."
        )

    if not parsed.path.lstrip("/").startswith(MANIFEST_PREFIX):
        raise ValueError(
            "Manifest URI is outside the incremental manifest path."
        )

    if not parsed.path.endswith("/manifest.json"):
        raise ValueError(
            "Expected an immutable manifest.json URI."
        )

    client = storage.Client()
    blob = client.bucket(GCS_BUCKET).blob(
        parsed.path.lstrip("/")
    )
    manifest = json.loads(blob.download_as_text())

    if manifest.get("status") != "completed":
        raise RuntimeError(
            "Incremental manifest is not completed."
        )

    if manifest.get("mode") != "incremental":
        raise RuntimeError(
            "Manifest is not an incremental extraction."
        )

    if manifest.get("source") != "postgres":
        raise RuntimeError(
            "Unexpected manifest source."
        )

    if manifest.get("schema") != SOURCE_SCHEMA:
        raise RuntimeError(
            "Unexpected PostgreSQL source schema."
        )

    if manifest.get("expected_tables") != TABLES:
        raise RuntimeError(
            "Manifest table list does not match the source."
        )

    successful_tables = manifest.get("successful_tables", {})

    if set(successful_tables) != set(TABLES):
        raise RuntimeError(
            "Manifest does not contain all successful tables."
        )

    run_id = manifest.get("run_id", "")

    if not re.fullmatch(r"[0-9a-f]{32}", run_id):
        raise RuntimeError(
            "Invalid incremental run ID."
        )

    for table, details in successful_tables.items():
        uri = details.get("gcs_uri")

        if uri is None:
            if details.get("rows") != 0:
                raise RuntimeError(
                    f"{table} has rows but no Parquet file URI."
                )
            continue

        expected_prefix = (
            f"gs://{GCS_BUCKET}/postgres/{SOURCE_SCHEMA}/{table}/"
            "incremental/"
        )

        if (
            not uri.startswith(expected_prefix)
            or not uri.endswith(
                f"/run_id={run_id}/data.parquet"
            )
        ):
            raise RuntimeError(
                f"Unexpected Parquet URI for table {table}: {uri}"
            )

    if set(manifest.get("next_watermarks", {})) != set(TABLES):
        raise RuntimeError(
            "Manifest has incomplete next watermarks."
        )

    return manifest


def merge_incremental_table(
    client: bigquery.Client,
    table_name: str,
    source_uri: str,
    run_id: str,
) -> int:
    """Load one Parquet file into staging and merge it into BigQuery raw."""

    target_id = (
        f"{GCP_PROJECT}.{BQ_RAW_DATASET}.{table_name}"
    )

    staging_name = f"_inc_{table_name}_{run_id}"
    staging_id = (
        f"{GCP_PROJECT}.{BQ_STAGING_DATASET}.{staging_name}"
    )

    target = client.get_table(target_id)
    target_columns = [field.name for field in target.schema]

    primary_key = INCREMENTAL_COLUMNS[table_name]["primary_key"]

    if primary_key not in target_columns:
        raise RuntimeError(
            f"Primary key {primary_key} is missing from {target_id}."
        )

    load_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )

    try:
        load_job = client.load_table_from_uri(
            source_uri,
            staging_id,
            job_config=load_config,
            location=BQ_LOCATION,
        )
        load_job.result()

        staging = client.get_table(staging_id)
        staging_columns = {
            field.name for field in staging.schema
        }

        # Check that staging contains every destination column.
        missing_columns = set(target_columns) - staging_columns

        if missing_columns:
            raise RuntimeError(
                f"Staging table for {table_name} is missing columns: "
                f"{sorted(missing_columns)}"
            )

        # Check that corresponding columns have matching data types.
        target_types = {
            field.name: field.field_type
            for field in target.schema
        }

        staging_types = {
            field.name: field.field_type
            for field in staging.schema
        }

        type_mismatches = {
            column: (
                target_types[column],
                staging_types[column],
            )
            for column in target_columns
            if target_types[column] != staging_types[column]
        }

        if type_mismatches:
            raise RuntimeError(
                f"Schema type mismatch for {table_name}: "
                f"{type_mismatches}"
            )

        if staging.num_rows == 0:
            logger.info(
                "No rows to merge for %s.",
                table_name,
            )
            return 0

        quoted_columns = [
            f"`{column.replace('`', '``')}`"
            for column in target_columns
        ]

        quoted_pk = f"`{primary_key}`"

        update_columns = [
            column
            for column in target_columns
            if column != primary_key
        ]

        update_clause = ", ".join(
            f"T.`{column}` = S.`{column}`"
            for column in update_columns
        )

        insert_columns = ", ".join(quoted_columns)

        insert_values = ", ".join(
            f"S.{column}"
            for column in quoted_columns
        )

        # Merge staging records directly into the raw table.
        merge_sql = f"""
            MERGE `{target_id}` AS T
            USING `{staging_id}` AS S

            ON T.{quoted_pk} = S.{quoted_pk}

            WHEN MATCHED THEN
                UPDATE SET {update_clause}

            WHEN NOT MATCHED THEN
                INSERT ({insert_columns})
                VALUES ({insert_values})
        """

        client.query(
            merge_sql,
            location=BQ_LOCATION,
        ).result()

        logger.info(
            "Merged %s staged rows into %s.",
            staging.num_rows,
            target_id,
        )

        return staging.num_rows

    finally:
        try:
            client.delete_table(
                staging_id,
                not_found_ok=True,
            )
        except Exception:
            logger.exception(
                "Could not clean up staging table %s.",
                staging_id,
            )


def run_postgres_incremental_load(manifest_uri: str) -> dict:
    """Merge all incremental PostgreSQL extracts and advance checkpoint."""

    manifest = read_incremental_manifest(manifest_uri)

    client = bigquery.Client(project=GCP_PROJECT)

    merge_results = {}

    for table_name in TABLES:
        details = manifest["successful_tables"][table_name]
        source_uri = details["gcs_uri"]

        if source_uri is None:
            merge_results[table_name] = 0

            logger.info(
                "Skipping empty incremental extract: %s",
                table_name,
            )
            continue

        merge_results[table_name] = merge_incremental_table(
            client=client,
            table_name=table_name,
            source_uri=source_uri,
            run_id=manifest["run_id"],
        )

    # Advance the checkpoint only after every table has merged successfully.
    commit_postgres_checkpoint(
        watermarks=manifest["next_watermarks"],
        expected_generation=manifest["checkpoint_generation"],
    )

    return {
        "status": "completed",
        "run_id": manifest["run_id"],
        "merged_rows": merge_results,
    }


if __name__ == "__main__":
    import sys

    logging.basicConfig(level=logging.INFO)

    if len(sys.argv) != 2:
        raise SystemExit(
            "Usage: python -m "
            "cdebite.pipelines.postgres_incremental_load "
            "<manifest_gcs_uri>"
        )

    result = run_postgres_incremental_load(sys.argv[1])
    print(json.dumps(result, indent=2))

