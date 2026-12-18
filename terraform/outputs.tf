output "project_id" {
  description = "The GCP project hosting CDEBite infrastructure."
  value       = var.project_id
}

output "region" {
  description = "The primary GCP region."
  value       = var.region
}

output "raw_bucket_name" {
  description = "GCS bucket for raw source data."
  value       = google_storage_bucket.raw.name
}

output "curated_bucket_name" {
  description = "GCS bucket for curated data."
  value       = google_storage_bucket.curated.name
}

output "airflow_service_account_email" {
  description = "Service account used by the Airflow runtime."
  value       = google_service_account.airflow.email
}


output "sheets_ingestion_service_account" {
  description = "Service account email for Google Sheets ingestion."
  value       = google_service_account.sheets_ingestion.email
}
