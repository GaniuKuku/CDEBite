import os

PROJECT_DIR = os.getenv(
    "CDEBITE_PROJECT_DIR",
    "/home/dynamic/CDEBite",
)

PYTHON = os.getenv(
    "CDEBITE_PYTHON",
    f"{PROJECT_DIR}/.venv/bin/python",
)

DBT = os.getenv(
    "CDEBITE_DBT",
    f"{PROJECT_DIR}/.venv/bin/dbt",
)

GCP_PROJECT = "cdebite-517321"
BQ_LOCATION = "europe-west3"
GCS_BUCKET = "cdebite-raw-517321"
