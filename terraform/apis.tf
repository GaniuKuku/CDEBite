
# Enable the Google Sheets API.
resource "google_project_service" "sheets" {
  project = var.project_id
  service = "sheets.googleapis.com"

  disable_on_destroy         = false
  disable_dependent_services = false
}

# Enable the Google Drive API.
resource "google_project_service" "drive" {
  project = var.project_id
  service = "drive.googleapis.com"

  disable_on_destroy         = false
  disable_dependent_services = false
}

# Enable IAM Service Account Credentials API.
resource "google_project_service" "iamcredentials" {
  project = var.project_id
  service = "iamcredentials.googleapis.com"

  disable_on_destroy         = false
  disable_dependent_services = false
}