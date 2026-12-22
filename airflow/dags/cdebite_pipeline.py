import sys
import json
from pathlib import Path
from datetime import timedelta

import pendulum
from google.cloud import storage

from airflow.sdk import DAG, TaskGroup
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.smtp.notifications.smtp import send_smtp_notification


DAG_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(DAG_DIR))

from config_ import (
    PROJECT_DIR,
    PYTHON,
    DBT,
    GCP_PROJECT,
    BQ_LOCATION,
    GCS_BUCKET,
)


POSTGRES_TABLES = [
    "couriers",
    "order_items",
    "orders",
    "payments",
    "restaurants",
    "users",
]


def resolve_postgres_snapshot():
    """Read and validate the latest completed PostgreSQL snapshot."""

    manifest_path = (
        "postgres/cde_capstone_project/_manifests/latest.json"
    )

    client = storage.Client()
    bucket = client.bucket(GCS_BUCKET)
    blob = bucket.blob(manifest_path)

    if not blob.exists():
        raise RuntimeError(
            f"PostgreSQL completion manifest not found: "
            f"gs://{GCS_BUCKET}/{manifest_path}"
        )

    manifest = json.loads(blob.download_as_text())

    expected_tables = set(POSTGRES_TABLES)

    if manifest.get("status") != "completed":
        raise RuntimeError("PostgreSQL manifest is not completed.")

    if manifest.get("source") != "postgres":
        raise RuntimeError("Manifest source is not PostgreSQL.")

    if manifest.get("schema") != "cde_capstone_project":
        raise RuntimeError("Unexpected PostgreSQL schema in manifest.")

    if not manifest.get("run_id"):
        raise RuntimeError("Manifest is missing its run_id.")

    successful_tables = manifest.get("successful_tables", {})

    if set(successful_tables) != expected_tables:
        raise RuntimeError(
            "Manifest table validation failed. "
            f"Expected: {sorted(expected_tables)}. "
            f"Found: {sorted(successful_tables)}."
        )

    if set(manifest.get("expected_tables", [])) != expected_tables:
        raise RuntimeError(
            "Manifest expected_tables validation failed."
        )

    resolved_uris = {}

    for table in POSTGRES_TABLES:
        uri = successful_tables[table].get("gcs_uri")

        expected_prefix = (
            f"gs://{GCS_BUCKET}/postgres/"
            f"cde_capstone_project/{table}/"
        )

        if not uri or not uri.startswith(expected_prefix):
            raise RuntimeError(
                f"Invalid GCS URI for PostgreSQL table {table}: {uri}"
            )

        if f"run_id={manifest['run_id']}/" not in uri:
            raise RuntimeError(
                f"Table {table} does not belong to manifest run "
                f"{manifest['run_id']}."
            )

        resolved_uris[table] = uri

    print(
        "Validated PostgreSQL snapshot:",
        manifest["run_id"],
    )

    return resolved_uris


def create_bq_load_task(
    task_id,
    table_name,
    source_uri,
    autodetect=False,
    discover_files=False,
):
    autodetect_option = " --autodetect" if autodetect else ""

    if discover_files:
        load_command = f"""
            set -euo pipefail

            object_listing=$(gcloud storage ls --recursive '{source_uri}')

            mapfile -t source_uris < <(
                printf '%s\\n' "$object_listing" |
                grep -E '\\.parquet$' || true
            )

            if [ -z "${{source_uris[0]:-}}" ]; then
                echo "No Parquet files found under {source_uri}"
                exit 1
            fi

            file_count=$(printf '%s\\n' "${{source_uris[@]}}" | wc -l)
            echo "Found $file_count Parquet files."

            source_uris_csv=$(IFS=,; echo "${{source_uris[*]}}")

            bq --location={BQ_LOCATION} load \
                --replace --source_format=PARQUET{autodetect_option} \
                {GCP_PROJECT}:cdebite_raw.{table_name} \
                "$source_uris_csv"
        """

    else:
        load_command = f"""
            set -euo pipefail

            bq --location={BQ_LOCATION} load \
                --replace --source_format=PARQUET{autodetect_option} \
                {GCP_PROJECT}:cdebite_raw.{table_name} \
                '{{{{ ti.xcom_pull(task_ids="postgres_source.resolve_postgres_snapshot")["{table_name}"] }}}}'
        """

    return BashOperator(
        task_id=task_id,
        bash_command=load_command,
    )


default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}


with DAG(
    dag_id="cdebite_multi_source_pipeline",
    description=(
        "Ingest CDEBite sources, load BigQuery raw tables, "
        "and build dbt models"
    ),
    start_date=pendulum.datetime(2026, 12, 21, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=3,
    dagrun_timeout=timedelta(hours=4),
    default_args=default_args,
    tags=["cdebite", "ingestion", "bigquery", "dbt"],
    on_failure_callback=send_smtp_notification(
        to="{{ conn.smtp_gmail.login }}",
        from_email="ganiukuku@gmail.com",
        smtp_conn_id="smtp_gmail",
        subject="[CDEBite] Pipeline failure: {{ dag.dag_id }}",
        html_content="""
            <h2>CDEBite pipeline failure</h2>
            <p>The pipeline execution has failed.</p>
            <p><strong>DAG:</strong> {{ dag.dag_id }}</p>
            <p><strong>Run ID:</strong> {{ dag_run.run_id }}</p>
            <p><strong>Logical date:</strong> {{ logical_date }}</p>
            <p>Please inspect the Airflow UI and task logs.</p>
        """,
    ),
) as dag:

    # PostgreSQL source
    with TaskGroup(group_id="postgres_source"):

        postgres_ingestion = BashOperator(
            task_id="postgres_ingestion",
            bash_command=(
                f'export PYTHONPATH="{PROJECT_DIR}/src" && '
                f'"{PYTHON}" -m cdebite.pipelines.postgres_ingestion'
            ),
            cwd=PROJECT_DIR,
        )

        resolve_postgres_snapshot_task = PythonOperator(
            task_id="resolve_postgres_snapshot",
            python_callable=resolve_postgres_snapshot,
        )

        postgres_load_tasks = [
            create_bq_load_task(
                task_id=f"load_postgres_{table}",
                table_name=table,
                source_uri=(
                    "{{ ti.xcom_pull("
                    "task_ids='postgres_source.resolve_postgres_snapshot'"
                    f")['{table}'] }}"
                ),
            )
            for table in POSTGRES_TABLES
        ]

        postgres_ingestion >> resolve_postgres_snapshot_task
        resolve_postgres_snapshot_task >> postgres_load_tasks

    # Amazon S3 source
    with TaskGroup(group_id="s3_source"):

        s3_ingestion = BashOperator(
            task_id="s3_ingestion",
            bash_command=(
                'export AWS_PROFILE="cdebite" && '
                f'export PYTHONPATH="{PROJECT_DIR}/src" && '
                f'"{PYTHON}" -m cdebite.pipelines.s3_ingestion'
            ),
            cwd=PROJECT_DIR,
        )

        s3_tables = [
            "app_events",
            "driver_gps_pings",
        ]

        s3_load_tasks = [
            create_bq_load_task(
                task_id=f"load_s3_{table}",
                table_name=table,
                source_uri=f"gs://{GCS_BUCKET}/s3/cdebite/{table}/",
                autodetect=True,
                discover_files=True,
            )
            for table in s3_tables
        ]

        s3_ingestion >> s3_load_tasks

    # Google Sheets source
    with TaskGroup(group_id="sheets_source"):

        sheets_ingestion = BashOperator(
            task_id="sheets_ingestion",
            bash_command=(
                'export GOOGLE_APPLICATION_CREDENTIALS="$HOME/.config/gcloud/application_default_credentials.json" && '
                f'export PYTHONPATH="{PROJECT_DIR}/src" && '
                f'"{PYTHON}" -m cdebite.pipelines.sheets_ingestion'
            ),
            cwd=PROJECT_DIR,
        )

        sheets_tables = [
            "support_refunds_disputes",
            "restuarant_commission_contracts",
            "marketing_campaigns_promos",
            "courier_shifts_incentives",
        ]

        sheets_load_tasks = [
            create_bq_load_task(
                task_id=f"load_sheets_{table}",
                table_name=table,
                source_uri=(
                    f"gs://{GCS_BUCKET}/google_sheets/{table}/data.parquet"
                ),
                autodetect=True,
            )
            for table in sheets_tables
        ]

        sheets_ingestion >> sheets_load_tasks

    # Final transformation and testing
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f'"{DBT}" build --project-dir "{PROJECT_DIR}/dbt"',
        cwd=PROJECT_DIR,
    )

    [
        *postgres_load_tasks,
        *s3_load_tasks,
        *sheets_load_tasks,
    ] >> dbt_build