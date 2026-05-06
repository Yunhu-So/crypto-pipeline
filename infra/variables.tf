variable "project_id" {
  type        = string
  description = "GCP project ID where resources will be provisioned."
}

variable "region" {
  type        = string
  description = "BigQuery dataset location (multi-region or region)."
  default     = "US"
}

variable "raw_partition_expiration_ms" {
  type        = number
  description = "Partition expiration in milliseconds for crypto_raw.trades (default: 3 days)."
  default     = 259200000
}
