import json
from datetime import timedelta
from pathlib import Path
import sys

import pendulum
from google.cloud import storage

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.smtp.notifications.smtp import send_smtp_notification


DAG_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(DAG_DIR))

from config_ import GCP_PROJECT, BQ_LOCATION, GCS_BUCKET


POSTGRES_SCHEMA = "cde_capstone_project"

POSTGRES_TABLES = [
    "couriers",
    "order_items",
    "orders",
    "payments",
    "restaurants",
    "users",
]


def resolve_replay_snapshot(**context):
    """
    Validate an explicitly selected immutable PostgreSQL snapshot.

    The manifest URI must be supplied through the manual DAG run
    configuration as {"manifest_uri": "gs://.../manifest.json"}.
    """

    dag_run = context["dag_run"]
    conf = dag_run.conf or {}
    manifest_uri = conf.get("manifest_uri")

    if not manifest_uri:
        raise ValueError(
            "Missing manifest_uri. Supply an immutable manifest URI "
            "when triggering this DAG."
        )

    bucket_prefix = f"gs://{GCS_BUCKET}/"

    if not manifest_uri.startswith(bucket_prefix):
        raise ValueError(
            f"Manifest must be inside gs://{GCS_BUCKET}/"
        )

    manifest_path = manifest_uri[len(bucket_prefix):]

    if not manifest_path.endswith("/manifest.json"):
        raise ValueError(
            "Provide an immutable manifest.json URI, not latest.json."
        )

    client = storage.Client()
    bucket = client.bucket(GCS_BUCKET)
    manifest_blob = bucket.blob(manifest_path)

    if not manifest_blob.exists():
        raise FileNotFoundError(
            f"Manifest does not exist: {manifest_uri}"
        )

    manifest = json.loads(manifest_blob.download_as_text())

    if manifest.get("status") != "completed":
        raise ValueError("Selected PostgreSQL snapshot is not completed.")

    if manifest.get("source") != "postgres":
        raise ValueError("Selected manifest is not a PostgreSQL snapshot.")

    if manifest.get("schema") != POSTGRES_SCHEMA:
        raise ValueError("Unexpected PostgreSQL schema in manifest.")

    run_id = manifest.get("run_id")
    load_date = manifest.get("load_date")

    if not run_id or not load_date:
        raise ValueError("Manifest is missing run_id or load_date.")

    expected_manifest_path = (
        f"postgres/{POSTGRES_SCHEMA}/_manifests/"
        f"load_date={load_date}/run_id={run_id}/manifest.json"
    )

    if manifest_path != expected_manifest_path:
        raise ValueError(
            "Manifest URI does not match its declared load_date and run_id."
        )

    expected_tables = set(POSTGRES_TABLES)

    successful_tables = manifest.get("successful_tables", {})

    if set(successful_tables) != expected_tables:
        raise ValueError(
            "Snapshot does not contain exactly the six expected tables. "
            f"Found: {sorted(successful_tables)}"
        )

    if set(manifest.get("expected_tables", [])) != expected_tables:
        raise ValueError("Manifest expected_tables validation failed.")

    resolved_uris = {}

    for table in POSTGRES_TABLES:
        uri = successful_tables[table].get("gcs_uri")

        expected_uri = (
            f"gs://{GCS_BUCKET}/postgres/{POSTGRES_SCHEMA}/"
            f"{table}/load_date={load_date}/"
            f"run_id={run_id}/data.parquet"
        )

        if uri != expected_uri:
            raise ValueError(
                f"Unexpected snapshot URI for {table}: {uri}"
            )

        object_name = uri[len(bucket_prefix):]
        data_blob = bucket.blob(object_name)

        if not data_blob.exists():
            raise FileNotFoundError(
                f"Parquet file for {table} is missing: {uri}"
            )

        resolved_uris[table] = uri

    print("Validated PostgreSQL snapshot replay.")
    print(f"Manifest: {manifest_uri}")
    print(f"Run ID: {run_id}")
    print(f"Load date: {load_date}")
    print(f"Tables: {', '.join(POSTGRES_TABLES)}")

    return resolved_uris


default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}


with DAG(
    dag_id="cdebite_postgres_snapshot_replay",
    description=(
        "Restore PostgreSQL BigQuery raw tables from an explicitly "
        "selected completed GCS snapshot without re-extracting PostgreSQL."
    ),
    start_date=pendulum.datetime(2026, 12, 21, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=3,
    dagrun_timeout=timedelta(hours=2),
    default_args=default_args,
    tags=["cdebite", "postgres", "recovery", "backfill"],
    on_failure_callback=send_smtp_notification(
        to="{{ conn.smtp_gmail.login }}",
        from_email="ganiukuku@gmail.com",
        smtp_conn_id="smtp_gmail",
        subject="[CDEBite] Snapshot replay failure",
        html_content="""
            <h2>CDEBite PostgreSQL snapshot replay failed</h2>
            <p><strong>DAG:</strong> {{ dag.dag_id }}</p>
            <p><strong>Run ID:</strong> {{ dag_run.run_id }}</p>
            <p>Please inspect the Airflow task logs.</p>
        """,
    ),
) as dag:

    resolve_snapshot = PythonOperator(
        task_id="resolve_replay_snapshot",
        python_callable=resolve_replay_snapshot,
    )

    load_tasks = []

    for table in POSTGRES_TABLES:
        load_task = BashOperator(
            task_id=f"load_postgres_{table}",
            bash_command=f"""
                set -euo pipefail

                echo "Replaying PostgreSQL snapshot for {table}"

                bq --location={BQ_LOCATION} load \\
                    --replace --source_format=PARQUET \\
                    {GCP_PROJECT}:cdebite_raw.{table} \\
                    '{{{{ ti.xcom_pull(task_ids="resolve_replay_snapshot")["{table}"] }}}}'
            """,
        )

        load_tasks.append(load_task)

    resolve_snapshot >> load_tasks
