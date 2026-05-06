# --- Datasets ---

resource "google_bigquery_dataset" "crypto_raw" {
  dataset_id  = "crypto_raw"
  location    = var.region
  description = "Raw trade events ingested from Binance via Kafka."

  labels = {
    env     = "prod"
    project = "crypto-pipeline"
  }
}

resource "google_bigquery_dataset" "crypto_marts" {
  dataset_id  = "crypto_marts"
  location    = var.region
  description = "dbt-transformed OHLCV and volume summary mart tables."

  labels = {
    env     = "prod"
    project = "crypto-pipeline"
  }
}

# --- Raw trades table ---

resource "google_bigquery_table" "trades" {
  dataset_id          = google_bigquery_dataset.crypto_raw.dataset_id
  table_id            = "trades"
  description         = "Raw Binance trade events loaded via BigQuery load jobs."
  deletion_protection = false

  time_partitioning {
    type                     = "DAY"
    field                    = "trade_time"
    expiration_ms            = var.raw_partition_expiration_ms
    require_partition_filter = false
  }

  schema = jsonencode([
    { name = "trade_id",       type = "INT64",     mode = "REQUIRED", description = "Binance trade ID." },
    { name = "symbol",         type = "STRING",    mode = "REQUIRED", description = "Trading pair symbol (e.g. BTCUSDT)." },
    { name = "price",          type = "FLOAT64",   mode = "REQUIRED", description = "Trade execution price." },
    { name = "quantity",       type = "FLOAT64",   mode = "REQUIRED", description = "Trade quantity in base asset." },
    { name = "trade_time",     type = "TIMESTAMP", mode = "REQUIRED", description = "Time the trade was executed on Binance (UTC)." },
    { name = "event_time",     type = "TIMESTAMP", mode = "REQUIRED", description = "Time the WebSocket event was generated (UTC)." },
    { name = "is_buyer_maker", type = "BOOL",      mode = "REQUIRED", description = "True if the buyer was the market maker." },
    { name = "ingested_at",    type = "TIMESTAMP", mode = "REQUIRED", description = "UTC timestamp when the row was loaded into BigQuery." },
  ])
}

# --- Service account ---

resource "google_service_account" "pipeline_sa" {
  account_id   = "crypto-pipeline-sa"
  display_name = "Crypto Pipeline Service Account"
  description  = "Used by the Kafka consumer to load data into BigQuery and by dbt to transform it."
}

# --- IAM: dataset-level editor ---

resource "google_bigquery_dataset_iam_member" "raw_editor" {
  dataset_id = google_bigquery_dataset.crypto_raw.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.pipeline_sa.email}"
}

resource "google_bigquery_dataset_iam_member" "marts_editor" {
  dataset_id = google_bigquery_dataset.crypto_marts.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.pipeline_sa.email}"
}

# --- IAM: project-level job user ---

resource "google_project_iam_member" "job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.pipeline_sa.email}"
}
