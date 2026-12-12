resource "google_storage_bucket" "raw" {
  name     = "cdebite-raw-517321"
  location = var.region

  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false

  labels = local.common_labels
}

resource "google_storage_bucket" "curated" {
  name     = "cdebite-curated-517321"
  location = var.region

  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false

  labels = local.common_labels
}
