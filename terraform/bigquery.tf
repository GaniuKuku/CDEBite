# Enable the BigQuery API.
resource "google_project_service" "bigquery" {
  project = var.project_id
  service = "bigquery.googleapis.com"

  disable_on_destroy         = false
  disable_dependent_services = false
}

# BigQuery raw dataset.
resource "google_bigquery_dataset" "raw" {
  project     = var.project_id
  dataset_id  = "cdebite_raw"
  location    = var.region
  description = "Raw source data ingested into the CDEBite warehouse."

  delete_contents_on_destroy = false

  depends_on = [google_project_service.bigquery]
}

# BigQuery staging dataset.
resource "google_bigquery_dataset" "stg" {
  project     = var.project_id
  dataset_id  = "cdebite_stg"
  location    = var.region
  description = "Cleaned and standardized source data."

  delete_contents_on_destroy = false

  depends_on = [google_project_service.bigquery]
}

# BigQuery intermediate dataset.
resource "google_bigquery_dataset" "int" {
  project     = var.project_id
  dataset_id  = "cdebite_int"
  location    = var.region
  description = "Intermediate business transformations and joins."

  delete_contents_on_destroy = false

  depends_on = [google_project_service.bigquery]
}

# BigQuery marts dataset.
resource "google_bigquery_dataset" "marts" {
  project     = var.project_id
  dataset_id  = "cdebite_marts"
  location    = var.region
  description = "Analytics-ready dimensional models and reporting tables."

  delete_contents_on_destroy = false

  depends_on = [google_project_service.bigquery]
}
