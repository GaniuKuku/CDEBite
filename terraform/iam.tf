
# Enable the IAM API.
resource "google_project_service" "iam" {
  project = var.project_id
  service = "iam.googleapis.com"

  disable_on_destroy         = false
  disable_dependent_services = false
}

# Dedicated identity for the Airflow runtime.
resource "google_service_account" "airflow" {
  project      = var.project_id
  account_id   = "cdebite-airflow-runtime"
  display_name = "CDEBite Airflow Runtime"
  description  = "Runtime identity for Airflow workloads and data pipelines."

  depends_on = [google_project_service.iam]
}

# GCS object access.
resource "google_storage_bucket_iam_member" "raw_airflow" {
  bucket = google_storage_bucket.raw.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.airflow.email}"
}

resource "google_storage_bucket_iam_member" "curated_airflow" {
  bucket = google_storage_bucket.curated.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.airflow.email}"
}

# Permission to execute BigQuery jobs.
resource "google_project_iam_member" "airflow_bigquery_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.airflow.email}"
}

# BigQuery dataset access.
resource "google_bigquery_dataset_iam_member" "airflow_raw_editor" {
  project    = var.project_id
  dataset_id = google_bigquery_dataset.raw.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.airflow.email}"
}

resource "google_bigquery_dataset_iam_member" "airflow_stg_editor" {
  project    = var.project_id
  dataset_id = google_bigquery_dataset.stg.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.airflow.email}"
}

resource "google_bigquery_dataset_iam_member" "airflow_int_editor" {
  project    = var.project_id
  dataset_id = google_bigquery_dataset.int.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.airflow.email}"
}

resource "google_bigquery_dataset_iam_member" "airflow_marts_editor" {
  project    = var.project_id
  dataset_id = google_bigquery_dataset.marts.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.airflow.email}"
}

# Dedicated identity for Google Sheets ingestion.
resource "google_service_account" "sheets_ingestion" {
  project      = var.project_id
  account_id   = "cdebite-sheets-ingestion"
  display_name = "CDEBite Sheets Ingestion"
  description  = "Identity for reading CDEBite operational and commercial Google Sheets."

  depends_on = [google_project_service.iam]
}

# Allow the local developer account to impersonate the Sheets service account.
resource "google_service_account_iam_member" "sheets_impersonation" {
  service_account_id = google_service_account.sheets_ingestion.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "user:ganiukuku@gmail.com"

  depends_on = [google_project_service.iamcredentials]
}

# Allow Google Sheets ingestion to write raw Parquet files.
resource "google_storage_bucket_iam_member" "raw_sheets_ingestion" {
  bucket = google_storage_bucket.raw.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.sheets_ingestion.email}"
}