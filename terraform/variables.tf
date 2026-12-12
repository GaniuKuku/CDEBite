variable "project_id" {
  description = "The GCP project ID for CDEBite infrastructure."
  type        = string
  default     = "cdebite-517321"
}

variable "region" {
  description = "The primary GCP region for CDEBite resources."
  type        = string
  default     = "europe-west3"
}

variable "environment" {
  description = "Deployment environment."
  type        = string
  default     = "dev"
}