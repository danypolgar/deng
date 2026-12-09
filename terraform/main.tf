# GCP resources for the Polymarket calibration pipeline (DENG HS26, Team 04).
#
#   GCS bucket        data lake: raw JSON from the APIs, written directly by the pipeline
#   BigQuery datasets raw (external tables over the lake + run log), staging (views,
#                     candidate tables), marts (curated tables for the analyst)
#   Service account   the identity the pipeline runs as; least privilege on exactly these resources
#
# Tables and views are created by the pipeline (`init-db`, transformations/sql/bigquery/),
# next to the SQL that uses them. Terraform owns the containers and the permissions.

locals {
  bucket_name = var.bucket_name != "" ? var.bucket_name : "${var.project_id}-polymarket-lake"
  datasets = {
    raw     = "Raw layer: external tables over the GCS lake and the pipeline run log"
    staging = "Staging layer: parsed and typed views, candidate tables of the write-audit-publish step"
    marts   = "Curated tables for calibration analysis (published only after the data-quality checks pass)"
  }
  labels = {
    project = "deng-hs26"
    team    = "team04"
  }
}

resource "google_project_service" "apis" {
  for_each = toset([
    "storage.googleapis.com",
    "bigquery.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com", # short-lived tokens for impersonation
  ])
  service            = each.value
  disable_on_destroy = false
}

# ------------------------------------------------------------------------ data lake ----
resource "google_storage_bucket" "lake" {
  name     = local.bucket_name
  location = var.region
  labels   = local.labels

  storage_class               = "STANDARD"
  uniform_bucket_level_access = true # IAM only, no object ACLs
  public_access_prevention    = "enforced"
  force_destroy               = false # `terraform destroy` must not silently delete the lake

  # Keeps overwritten/deleted objects for 7 days: a bad run can be undone.
  # No age-based deletion of current objects: staging keeps the latest record of every market,
  # so deleting old objects would silently drop markets that were not fetched again.
  versioning {
    enabled = true
  }
  lifecycle_rule {
    condition {
      days_since_noncurrent_time = 7
      with_state                 = "ARCHIVED"
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.apis]
}

# ------------------------------------------------------------------------ warehouse ----
resource "google_bigquery_dataset" "ds" {
  for_each    = local.datasets
  dataset_id  = each.key
  description = each.value
  location    = var.region # must match the bucket for external tables
  labels      = local.labels

  delete_contents_on_destroy = false

  depends_on = [google_project_service.apis]
}

# --------------------------------------------------------------- service account ----
resource "google_service_account" "pipeline" {
  account_id   = "deng-pipeline"
  display_name = "Polymarket pipeline (DENG HS26)"
  description  = "Runs ingestion and transformations. Write access to the lake bucket and the three datasets only."
  depends_on   = [google_project_service.apis]
}

# Read/write objects in the lake bucket only (no bucket admin, no other buckets).
resource "google_storage_bucket_iam_member" "pipeline_lake" {
  bucket = google_storage_bucket.lake.name
  role   = "roles/storage.objectAdmin"
  member = google_service_account.pipeline.member
}

# Create/replace tables and views in the three datasets only.
resource "google_bigquery_dataset_iam_member" "pipeline_editor" {
  for_each   = google_bigquery_dataset.ds
  dataset_id = each.value.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = google_service_account.pipeline.member
}

# Running query/copy jobs is a project-level permission in BigQuery.
resource "google_project_iam_member" "pipeline_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = google_service_account.pipeline.member
}

# Operators get short-lived tokens for the service account. No service-account key is
# created, so there is no long-lived secret to leak or rotate.
resource "google_service_account_iam_member" "operator_impersonation" {
  for_each           = toset(var.operators)
  service_account_id = google_service_account.pipeline.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = each.value
}
