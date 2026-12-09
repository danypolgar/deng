variable "project_id" {
  description = "GCP project that holds the data lake and the warehouse."
  type        = string
}

variable "region" {
  description = "Location of the bucket and the BigQuery datasets. Both must be in the same location so BigQuery can read the lake."
  type        = string
  default     = "europe-west6" # Zurich
}

variable "bucket_name" {
  description = "Globally unique name of the data-lake bucket. Empty = <project_id>-polymarket-lake."
  type        = string
  default     = ""
}

variable "operators" {
  description = "Principals allowed to run the pipeline as its service account (impersonation, no key file), e.g. [\"user:alice@example.com\"]."
  type        = list(string)
  default     = []
}
