# OPTIONAL cloud backend. The pipeline runs fully locally by default; apply this only when you
# want BACKEND=gcp (GCS data lake + BigQuery warehouse). See "Going to GCP" in the README.
terraform {
  required_version = ">= 1.0"
  backend "local" {} # switch to "gcs" to keep state online
  required_providers {
    google = {
      source = "hashicorp/google"
    }
  }
}

# Credentials come from Application Default Credentials: set GOOGLE_APPLICATION_CREDENTIALS to your
# service-account key path, or run `gcloud auth application-default login`. Nothing is read from
# a key file checked into this directory.
provider "google" {
  project = var.project
  region  = var.region
}

locals {
  data_lake_bucket = "${var.lake_bucket_prefix}_${var.project}"
}

# Data lake: raw weekly feed JSON and SBDB snapshots (raw/feed/..., raw/sbdb/...).
# No auto-delete lifecycle rule: the raw files are the source of truth for reprocessing.
resource "google_storage_bucket" "data_lake" {
  name                        = local.data_lake_bucket
  location                    = var.region
  storage_class               = var.storage_class
  uniform_bucket_level_access = true
  force_destroy               = false
}

# One BigQuery dataset per layer: raw (loaded by Python), staging (dbt views), marts (dbt tables).
resource "google_bigquery_dataset" "layers" {
  for_each   = toset([var.bq_dataset_raw, var.bq_dataset_staging, var.bq_dataset_marts])
  dataset_id = each.value
  project    = var.project
  location   = var.region
}
