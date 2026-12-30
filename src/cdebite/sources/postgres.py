
import logging
import os
from collections.abc import Iterator
from uuid import uuid4

import psycopg
from psycopg import sql

logger = logging.getLogger(__name__)

SOURCE_SCHEMA = "cde_capstone_project"

TABLES = [
    "users",
    "restaurants",
    "orders",
    "order_items",
    "payments",
    "couriers",
]


# Timestamp and primary-key columns used for incremental extraction.
INCREMENTAL_COLUMNS = {
    "users": {"watermark": "updated_at", "primary_key": "user_id"},
    "restaurants": {
        "watermark": "updated_at",
        "primary_key": "restaurant_id",
    },
    "orders": {"watermark": "updated_at", "primary_key": "order_id"},
    "payments": {"watermark": "updated_at", "primary_key": "payment_id"},
    "order_items": {
        "watermark": "created_at",
        "primary_key": "order_item_id",
    },
    "couriers": {"watermark": "created_at", "primary_key": "courier_id"},
}


def get_connection():
    """Create a connection to the source PostgreSQL database."""
    return psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=20,
    )


def extract_table(
    conn,
    table_name: str,
    schema_name: str = SOURCE_SCHEMA,
    batch_size: int = 5000,
) -> Iterator[list[dict]]:
    """Stream a source table in batches using a server-side cursor."""

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")

    query = sql.SQL("SELECT * FROM {}.{}").format(
        sql.Identifier(schema_name),
        sql.Identifier(table_name),
    )

    cursor_name = f"extract_{uuid4().hex}"

    with conn.cursor(name=cursor_name) as cursor:
        cursor.execute(query)

        columns = [column.name for column in cursor.description]

        while rows := cursor.fetchmany(batch_size):
            yield [
                dict(zip(columns, row))
                for row in rows
            ]



def extract_table_since(
    conn,
    table_name: str,
    watermark_value,
    upper_bound=None,
    schema_name: str = SOURCE_SCHEMA,
    batch_size: int = 5000,
) -> Iterator[list[dict]]:
    """Stream records within an incremental timestamp window."""

    if table_name not in INCREMENTAL_COLUMNS:
        raise ValueError(
            f"No incremental configuration for table: {table_name}"
        )

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")

    if upper_bound is None:
        return

    config = INCREMENTAL_COLUMNS[table_name]
    watermark_column = config["watermark"]
    primary_key = config["primary_key"]

    query = sql.SQL(
        """
        SELECT *
        FROM {}.{}
        WHERE {} >= %s
          AND {} <= %s
        ORDER BY {}, {}
        """
    ).format(
        sql.Identifier(schema_name),
        sql.Identifier(table_name),
        sql.Identifier(watermark_column),
        sql.Identifier(watermark_column),
        sql.Identifier(watermark_column),
        sql.Identifier(primary_key),
    )

    cursor_name = f"incremental_{uuid4().hex}"

    with conn.cursor(name=cursor_name) as cursor:
        cursor.execute(query, (watermark_value, upper_bound))

        columns = [column.name for column in cursor.description]

        while rows := cursor.fetchmany(batch_size):
            yield [
                dict(zip(columns, row))
                for row in rows
            ]


def get_table_max_watermark(
    conn,
    table_name: str,
    schema_name: str = SOURCE_SCHEMA,
):
    """Capture the current maximum source timestamp for a table."""

    if table_name not in INCREMENTAL_COLUMNS:
        raise ValueError(
            f"No incremental configuration for table: {table_name}"
        )

    watermark_column = INCREMENTAL_COLUMNS[table_name]["watermark"]

    query = sql.SQL(
        "SELECT MAX({}) FROM {}.{}"
    ).format(
        sql.Identifier(watermark_column),
        sql.Identifier(schema_name),
        sql.Identifier(table_name),
    )

    with conn.cursor() as cursor:
        cursor.execute(query)
        return cursor.fetchone()[0]


def extract_tables(
    conn,
    tables: list[str] = TABLES,
    schema_name: str = SOURCE_SCHEMA,
    batch_size: int = 5000,
) -> dict:
    """Extract multiple tables and record individual table outcomes."""

    summary = {
        "successful_tables": {},
        "failed_tables": {},
    }

    for table in tables:
        batch_count = 0
        row_count = 0

        try:
            for batch in extract_table(
                conn=conn,
                table_name=table,
                schema_name=schema_name,
                batch_size=batch_size,
            ):
                batch_count += 1
                row_count += len(batch)

            conn.commit()

            summary["successful_tables"][table] = {
                "batches": batch_count,
                "rows": row_count,
            }

            logger.info(
                "Extracted table %s: %s rows across %s batches",
                table,
                row_count,
                batch_count,
            )

        except Exception as exc:
            conn.rollback()

            summary["failed_tables"][table] = str(exc)

            logger.exception(
                "Failed to extract table %s",
                table,
            )

    return summary
