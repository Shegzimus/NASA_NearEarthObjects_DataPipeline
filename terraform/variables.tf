variable "project" {
  description = "Your GCP project ID"
  type        = string
}

variable "region" {
  description = "Region/location for the bucket and BigQuery datasets"
  type        = string
  default     = "europe-west3"
}

variable "lake_bucket_prefix" {
  description = "Bucket name prefix; the project id is appended to keep it globally unique"
  type        = string
  default     = "neows_lake"
}

variable "storage_class" {
  type    = string
  default = "STANDARD"
}

variable "bq_dataset_raw" {
  description = "Dataset the Python loaders write to (RAW_SCHEMA)"
  type        = string
  default     = "raw"
}

variable "bq_dataset_staging" {
  description = "Dataset for dbt staging views (STAGING_SCHEMA)"
  type        = string
  default     = "staging"
}

variable "bq_dataset_marts" {
  description = "Dataset for dbt marts (MARTS_SCHEMA)"
  type        = string
  default     = "marts"
}
