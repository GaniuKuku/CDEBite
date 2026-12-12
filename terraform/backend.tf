terraform {
  backend "gcs" {
    bucket = "cdebite-517321-tfstate"
    prefix = "terraform/state"
  }
}
