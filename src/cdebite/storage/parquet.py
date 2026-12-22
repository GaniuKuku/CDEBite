import logging
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID, uuid4

import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)


def build_arrow_schema(
    conn,
    table_name: str,
    schema_name: str = "cde_capstone_project",
) -> pa.Schema:
    """Build a stable Arrow schema from PostgreSQL column metadata."""

    with conn.cursor() as cursor:
        cursor.execute(
            """
            SELECT
                column_name,
                data_type,
                udt_name,
                is_nullable,
                numeric_precision,
                numeric_scale
            FROM information_schema.columns
            WHERE table_schema = %s
              AND table_name = %s
            ORDER BY ordinal_position
            """,
            (schema_name, table_name),
        )
        columns = cursor.fetchall()

    if not columns:
        raise ValueError(
            f"No columns found for {schema_name}.{table_name}"
        )

    fields = []

    for (
        column_name,
        data_type,
        udt_name,
        is_nullable,
        precision,
        scale,
    ) in columns:

        if udt_name == "uuid":
            arrow_type = pa.string()

        elif data_type in (
            "character varying",
            "character",
            "text",
        ):
            arrow_type = pa.string()

        elif data_type == "integer":
            arrow_type = pa.int32()

        elif data_type == "boolean":
            arrow_type = pa.bool_()

        elif data_type == "timestamp with time zone":
            arrow_type = pa.timestamp("us", tz="UTC")

        elif data_type == "numeric":
            if precision is None or scale is None:
                raise ValueError(
                    f"Unbounded numeric column: "
                    f"{table_name}.{column_name}"
                )

            if precision > 38:
                arrow_type = pa.decimal256(precision, scale)
            else:
                arrow_type = pa.decimal128(precision, scale)

        else:
            raise TypeError(
                f"Unsupported PostgreSQL type: "
                f"{data_type} ({udt_name}) "
                f"for {table_name}.{column_name}"
            )

        fields.append(
            pa.field(
                column_name,
                arrow_type,
                nullable=(is_nullable == "YES"),
            )
        )

    fields.extend([
        pa.field("source_table", pa.string(), nullable=False),
        pa.field(
            "loaded_at",
            pa.timestamp("us", tz="UTC"),
            nullable=False,
        ),
        pa.field("extraction_run_id", pa.string(), nullable=False),
    ])

    return pa.schema(fields)


def write_parquet(
    batches,
    table_name: str,
    arrow_schema: pa.Schema,
    output_dir: str = "data/raw",
    run_id: str | None = None,
) -> dict:
    """Write streamed batches to a schema-controlled Parquet file."""

    run_id = run_id or uuid4().hex
    loaded_at = datetime.now(timezone.utc)

    output_path = (
        Path(output_dir)
        / "postgres"
        / table_name
        / f"run_id={run_id}"
        / "data.parquet"
    )

    output_path.parent.mkdir(parents=True, exist_ok=True)

    writer = None
    row_count = 0

    try:
        writer = pq.ParquetWriter(
            output_path,
            arrow_schema,
            compression="snappy",
        )

        for batch in batches:
            if not batch:
                continue

            records = []

            for row in batch:
                record = {
                    key: str(value) if isinstance(value, UUID) else value
                    for key, value in row.items()
                }

                record.update({
                    "source_table": table_name,
                    "loaded_at": loaded_at,
                    "extraction_run_id": run_id,
                })

                records.append(record)

            arrow_table = pa.Table.from_pylist(
                records,
                schema=arrow_schema,
            )

            writer.write_table(arrow_table)
            row_count += len(batch)

        writer.close()
        writer = None

        logger.info(
            "Wrote %s rows from %s to %s",
            row_count,
            table_name,
            output_path,
        )

        return {
            "table": table_name,
            "rows": row_count,
            "path": str(output_path),
            "run_id": run_id,
        }

    except Exception:
        if writer is not None:
            try:
                writer.close()
            except Exception:
                logger.exception("Failed to close Parquet writer")

        if output_path.exists():
            output_path.unlink()

        raise


def write_sheets_parquet(
    records: list[dict],
    columns: list[str],
    dataset_name: str,
    source_tab: str,
    output_dir: str = "data/raw",
    run_id: str | None = None,
) -> dict:
    """Write Google Sheets records to a schema-controlled Parquet file."""

    run_id = run_id or uuid4().hex
    loaded_at = datetime.now(timezone.utc)

    metadata_fields = [
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("source_tab", pa.string(), nullable=False),
        pa.field("loaded_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("extraction_run_id", pa.string(), nullable=False),
    ]

    # Infer stable Arrow types from the extracted values.
    fields = []

    for column in columns:
        values = [
            record.get(column)
            for record in records
            if record.get(column) not in (None, "")
        ]

        if not values:
            arrow_type = pa.string()
        elif all(isinstance(v, bool) for v in values):
            arrow_type = pa.bool_()
        elif all(
            isinstance(v, (int, float)) and not isinstance(v, bool)
            for v in values
        ):
            arrow_type = pa.float64()
        elif all(isinstance(v, str) for v in values):
            arrow_type = pa.string()
        else:
            raise TypeError(
                f"Mixed or unsupported values in "
                f"{dataset_name}.{column}"
            )

        fields.append(pa.field(column, arrow_type, nullable=True))

    schema = pa.schema(fields + metadata_fields)

    output_path = (
        Path(output_dir)
        / "google_sheets"
        / dataset_name
        / "data.parquet"
    )

    output_path.parent.mkdir(parents=True, exist_ok=True)

    enriched_records = []

    for record in records:
        enriched_record = dict(record)
        enriched_record.update({
            "source_file": dataset_name,
            "source_tab": source_tab,
            "loaded_at": loaded_at,
            "extraction_run_id": run_id,
        })
        enriched_records.append(enriched_record)

    writer = None

    try:
        writer = pq.ParquetWriter(
            output_path,
            schema,
            compression="snappy",
        )

        if enriched_records:
            table = pa.Table.from_pylist(
                enriched_records,
                schema=schema,
            )
            writer.write_table(table)

        writer.close()
        writer = None

        logger.info(
            "Wrote %s rows from Google Sheet %s to %s",
            len(records),
            dataset_name,
            output_path,
        )

        return {
            "table": dataset_name,
            "rows": len(records),
            "path": str(output_path),
            "run_id": run_id,
        }

    except Exception:
        if writer is not None:
            try:
                writer.close()
            except Exception:
                logger.exception("Failed to close Parquet writer")

        if output_path.exists():
            output_path.unlink()

        raise
