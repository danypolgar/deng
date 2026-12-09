output "bucket" {
  description = "Data-lake bucket: GCS_BUCKET in .env"
  value       = google_storage_bucket.lake.name
}

output "service_account" {
  description = "Pipeline identity: use it with gcloud auth application-default login --impersonate-service-account"
  value       = google_service_account.pipeline.email
}

output "datasets" {
  value = [for d in google_bigquery_dataset.ds : "${var.project_id}.${d.dataset_id}"]
}

output "env" {
  description = "Lines for .env"
  value       = <<-EOT
    STORAGE_BACKEND=gcp
    GCP_PROJECT=${var.project_id}
    GCS_BUCKET=${google_storage_bucket.lake.name}
    BQ_LOCATION=${var.region}
  EOT
}
