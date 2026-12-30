
import json
import logging
from datetime import datetime, timezone

from google.api_core.exceptions import PreconditionFailed
from google.cloud import storage

from cdebite.sources.postgres import (
    INCREMENTAL_COLUMNS,
    SOURCE_SCHEMA,
)

logger = logging.getLogger(__name__)

BUCKET_NAME = "cdebite-raw-517321"

CHECKPOINT_PATH = (
    f"postgres/{SOURCE_SCHEMA}/_checkpoints/incremental.json"
)

DEFAULT_WATERMARK = "1970-01-01T00:00:00+00:00"


def load_postgres_checkpoint() -> dict:
    """Load the last committed watermark for each PostgreSQL table."""

    client = storage.Client()
    bucket = client.bucket(BUCKET_NAME)
    blob = bucket.blob(CHECKPOINT_PATH)

    if not blob.exists():
        logger.info(
            "No incremental checkpoint found. "
            "Using the initial baseline."
        )

        return {
            "watermarks": {
                table: DEFAULT_WATERMARK
                for table in INCREMENTAL_COLUMNS
            },
            "generation": None,
        }

    blob.reload()
    checkpoint = json.loads(blob.download_as_text())

    if checkpoint.get("source") != "postgres":
        raise RuntimeError("Invalid checkpoint source.")

    if checkpoint.get("schema") != SOURCE_SCHEMA:
        raise RuntimeError("Invalid checkpoint schema.")

    watermarks = checkpoint.get("watermarks", {})

    if set(watermarks) != set(INCREMENTAL_COLUMNS):
        raise RuntimeError(
            "Checkpoint does not contain all expected tables."
        )

    # Validate that all stored timestamps can be parsed.
    for table, value in watermarks.items():
        try:
            parsed = datetime.fromisoformat(value)

            if parsed.tzinfo is None:
                raise ValueError("Timestamp must include a timezone.")

        except (TypeError, ValueError) as exc:
            raise RuntimeError(
                f"Invalid watermark for {table}: {value}"
            ) from exc

    logger.info("Loaded PostgreSQL incremental checkpoints.")

    return {
        "watermarks": watermarks,
        "generation": int(blob.generation),
    }


def commit_postgres_checkpoint(
    watermarks: dict,
    expected_generation: int | None,
) -> None:
    """Commit watermarks after successful downstream processing."""

    if set(watermarks) != set(INCREMENTAL_COLUMNS):
        raise ValueError(
            "Cannot commit checkpoint: incomplete table watermarks."
        )

    for table, value in watermarks.items():
        parsed = datetime.fromisoformat(value)

        if parsed.tzinfo is None:
            raise ValueError(
                f"Watermark for {table} must include a timezone."
            )

    checkpoint = {
        "source": "postgres",
        "schema": SOURCE_SCHEMA,
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "watermarks": watermarks,
    }

    client = storage.Client()
    bucket = client.bucket(BUCKET_NAME)
    blob = bucket.blob(CHECKPOINT_PATH)

    try:
        blob.upload_from_string(
            json.dumps(checkpoint, indent=2),
            content_type="application/json",
            if_generation_match=(
                expected_generation
                if expected_generation is not None
                else 0
            ),
        )

    except PreconditionFailed as exc:
        raise RuntimeError(
            "Checkpoint changed during processing. "
            "Refusing to overwrite a newer checkpoint."
        ) from exc

    logger.info(
        "Committed PostgreSQL incremental checkpoint: gs://%s/%s",
        BUCKET_NAME,
        CHECKPOINT_PATH,
    )
