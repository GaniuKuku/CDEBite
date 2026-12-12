locals {
  common_labels = {
    project     = "cdebite"
    environment = var.environment
    managed_by  = "terraform"
  }
}
