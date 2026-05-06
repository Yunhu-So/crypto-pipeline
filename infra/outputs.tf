output "service_account_email" {
  description = "Email of the service account used by the pipeline."
  value       = google_service_account.pipeline_sa.email
}

output "raw_dataset_id" {
  description = "BigQuery dataset ID for raw ingested trades."
  value       = google_bigquery_dataset.crypto_raw.dataset_id
}

output "marts_dataset_id" {
  description = "BigQuery dataset ID for dbt mart models."
  value       = google_bigquery_dataset.crypto_marts.dataset_id
}
