# `terraform output -raw env_snippet >> ../airflow/.env` wires the pipeline to this infrastructure.
output "env_snippet" {
  description = "Lines to append to airflow/.env to switch the pipeline to GCP"
  value       = <<-EOT
    BACKEND=gcp
    DBT_TARGET=gcp
    GCP_PROJECT_ID=${var.project}
    GCP_LOCATION=${var.region}
    LAKE_URI=gs://${google_storage_bucket.data_lake.name}
    RAW_SCHEMA=${var.bq_dataset_raw}
    STAGING_SCHEMA=${var.bq_dataset_staging}
    MARTS_SCHEMA=${var.bq_dataset_marts}
    GOOGLE_APPLICATION_CREDENTIALS=/opt/airflow/credentials/gcp.json
  EOT
}

output "data_lake_bucket_name" {
  value = google_storage_bucket.data_lake.name
}
