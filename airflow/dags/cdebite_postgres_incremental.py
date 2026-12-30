import sys
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.smtp.notifications.smtp import send_smtp_notification
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

DAG_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(DAG_DIR))

from config_ import PROJECT_DIR, PYTHON


def resolve_incremental_manifest(**context):
    """Retrieve the immutable manifest URI from extraction output."""

    manifest_uri = context["ti"].xcom_pull(
        task_ids="postgres_incremental_extraction"
    )

    if not isinstance(manifest_uri, str):
        raise TypeError("Incremental extraction returned an invalid manifest URI.")

    if not manifest_uri.startswith("gs://"):
        raise RuntimeError("Incremental manifest URI is missing or invalid.")

    return manifest_uri


with DAG(
    dag_id="cdebite_postgres_incremental",
    description=(
        "Extract PostgreSQL changes, merge them into BigQuery, "
        "and advance incremental checkpoints."
    ),
    start_date=pendulum.datetime(2026, 12, 28, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    dagrun_timeout=timedelta(hours=3),
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=2),
    },
    tags=["cdebite", "postgres", "incremental", "bigquery"],
    on_failure_callback=send_smtp_notification(
        to="{{ conn.smtp_gmail.login }}",
        from_email="ganiukuku@gmail.com",
        smtp_conn_id="smtp_gmail",
        subject="[CDEBite] PostgreSQL incremental pipeline failure",
        html_content="""
            <h2>CDEBite incremental pipeline failure</h2>
            <p><strong>DAG:</strong> {{ dag.dag_id }}</p>
            <p><strong>Run ID:</strong> {{ dag_run.run_id }}</p>
            <p>Please inspect the Airflow UI and task logs.</p>
        """,
    ),
) as dag:

    postgres_incremental_extraction = BashOperator(
        task_id="postgres_incremental_extraction",
        bash_command=(
            f'export PYTHONPATH="{PROJECT_DIR}/src" && '
            f'"{PYTHON}" -m cdebite.pipelines.postgres_incremental'
        ),
        cwd=PROJECT_DIR,
    )

    resolve_manifest = PythonOperator(
        task_id="resolve_incremental_manifest",
        python_callable=resolve_incremental_manifest,
    )

    postgres_incremental_merge = BashOperator(
        task_id="postgres_incremental_merge",
        bash_command=(
            f'export PYTHONPATH="{PROJECT_DIR}/src" && '
            f'"{PYTHON}" -m '
            "cdebite.pipelines.postgres_incremental_load "
            "'{{ ti.xcom_pull(task_ids=\"resolve_incremental_manifest\") }}'"
        ),
        cwd=PROJECT_DIR,
        pool="postgres_raw_writes"
    )

    postgres_incremental_extraction >> resolve_manifest >> postgres_incremental_merge
