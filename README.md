# crypto-pipeline

A production-grade streaming data pipeline: **Binance WebSocket → Kafka → BigQuery → dbt → Great Expectations**, deployable by one developer on a laptop with a free GCP account.

---

## Table of Contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Tech Stack](#tech-stack)
4. [Reliability Patterns](#reliability-patterns)
5. [Cost Safety](#cost-safety)
6. [Repository Layout](#repository-layout)
7. [Data Flow](#data-flow)
8. [Data Models](#data-models)
9. [Data Quality](#data-quality)
10. [Prerequisites](#prerequisites)
11. [Getting Started](#getting-started)
12. [Future Improvements](#future-improvements)
13. [Visualization (Optional)](#visualization-optional)

---

## Overview

### Problem Statement

Cryptocurrency markets generate tens of thousands of trade events per second. Capturing, storing, and analyzing this data in near-real-time is a canonical data engineering challenge: low-latency ingest, at-least-once delivery guarantees, cost control, and correctness at the transformation layer.

### Goals

**Functional:**
- Ingest live BTC/USDT and ETH/USDT trade events from Binance.
- Store raw events in BigQuery for historical analysis.
- Produce clean OHLCV (open/high/low/close/volume) minute bars and hourly volume summaries.
- Validate data quality with automated checks at both the raw and mart layers.

**Engineering:**
- Demonstrate idempotent, at-least-once-safe ingest with deduplication at staging.
- Manual Kafka offset commits coupled to BigQuery load job success.
- Infrastructure-as-code for all warehouse resources (OpenTofu).
- CI pipeline for Python linting, SQL linting, and dbt parse validation.

**Portfolio:**
- Every architectural decision is deliberate and defensible. See [Reliability Patterns](#reliability-patterns) and [Cost Safety](#cost-safety) for the rationale.

### Non-Goals

- **Not optimized for HFT-grade latency.** The 30-second batch window and load-job approach introduce seconds of end-to-end latency. This is intentional — load jobs are free; streaming inserts are not.
- **Not designed for multi-region deployment.** Single GCP project, single BigQuery region, single Kafka broker. Adding geo-redundancy is a deferred concern.
- **Spark and Airflow are excluded by deliberate scope choice.** Transformation is handled by dbt (SQL-native, free to run locally). Orchestration is docker compose + shell scripts. This is simpler, cheaper, and sufficient for the data volumes involved.

---

## Architecture

```
                      Binance WebSocket
                   wss://stream.binance.com
                            |
                            v
                   +------------------+
                   |    Producer      |
                   |  (Python 3.11)   |
                   |  confluent-kafka |
                   |  websocket-client|
                   +--------+---------+
                            |  acks=all, idempotent, lz4
                            v
               +-------------------------+
               |      Apache Kafka       |
               |   KRaft single-node     |
               |   topic: raw_trades     |
               |   retention: 24 hours   |
               +--------+----------------+
                        |  manual offset commit
                        v
               +------------------+
               |    Consumer      |
               |  (Python 3.11)   |
               |  Pydantic valid. |
               |  batch 1k / 30s  |
               +--------+---------+
                        |  BQ load jobs (free)
                        v
          +---------------------------+
          |   BigQuery: crypto_raw    |
          |   table: trades           |
          |   partitioned by day      |
          |   expiry: 3 days          |
          +------------+--------------+
                       |  dbt build
                       v
          +---------------------------+
          |  BigQuery: crypto_marts   |
          |  mart_ohlcv (1-min bars)  |
          |  mart_volume_summary      |
          |  partitioned, expiry: 7d  |
          +------------+--------------+
                       |
                       |  scripts/run_ge.sh (batch, manual/cron)
                       v
          +---------------------------+
          |   Great Expectations      |
          |   raw_trades_suite        |
          |   mart_ohlcv_suite        |
          |   HTML data docs          |
          +---------------------------+
```

**Note:** Great Expectations runs as a separate batch process against BigQuery tables only. It is never in the consumer hot path. Lightweight ingest validation in the consumer uses Pydantic.

---

## Tech Stack

| Layer | Tool | Notes |
|---|---|---|
| Source | Binance Combined WebSocket | `wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade` |
| Buffer | Apache Kafka 3.7 (KRaft) | Single broker+controller, single topic `raw_trades` |
| Producer | Python 3.11, `confluent-kafka`, `websocket-client` | Auto-reconnect with backoff |
| Consumer | Python 3.11, `confluent-kafka`, `pydantic`, `google-cloud-bigquery` | Manual offset commit, BQ load jobs only |
| Warehouse | Google BigQuery (free tier) | Partitioned tables, short partition expirations |
| Transform | `dbt-bigquery` 1.8+ | Staging as views, marts as incremental |
| Quality | Great Expectations (against BQ only) | HTML data docs |
| IaC | OpenTofu 1.8+ | BigQuery datasets, raw table schema/partitioning, IAM |
| CI | GitHub Actions | `ruff`, `sqlfluff`, `dbt parse` (no warehouse) |
| Local infra | Docker Compose | Kafka, producer, consumer |

---

## Reliability Patterns

### Idempotent Deduplication at Staging

Kafka's at-least-once delivery guarantees mean the consumer may receive and load the same trade event more than once — most commonly when it restarts mid-batch before committing offsets. Rather than solving this at the transport layer (which would require exactly-once semantics and a transactional producer/consumer setup), deduplication is handled in `stg_trades`:

```sql
qualify row_number() over (
  partition by trade_id, symbol
  order by ingested_at desc
) = 1
```

This is the project's idempotency boundary. Downstream marts read from `stg_trades`, so duplicates are invisible to all mart logic.

### Manual Kafka Offset Commits

The consumer sets `enable.auto.commit=false`. Offsets are committed **only after** a BigQuery load job succeeds:

```
poll → validate → buffer → load_to_bq() → consumer.commit(asynchronous=False)
```

If the load job fails, the offset is not committed. On the next poll cycle (or after a consumer restart), Kafka redelivers those messages. Combined with deduplication at staging, this provides an at-least-once delivery guarantee with effectively-exactly-once semantics at the mart layer.

### WebSocket Auto-Reconnect

The producer uses `websocket-client`'s built-in `run_forever(reconnect=5)` — a 5-second backoff before each reconnect attempt. Every reconnect is logged. The producer exits cleanly on `SIGINT`/`SIGTERM`, flushing the Kafka producer buffer first.

### Partition-Keyed Events for Ordering

Producer publishes each trade with `key = symbol` (e.g. `"BTCUSDT"`). Kafka routes all events for the same symbol to the same partition, preserving per-symbol ordering. This is important for correct OHLCV computation: the `open` and `close` prices in `mart_ohlcv` are determined by `ORDER BY trade_time`.

### Incremental MERGE Marts with Lookback

Both mart models use `incremental_strategy='merge'`. On each run, they re-aggregate rows from a lookback window (5 minutes for OHLCV, 65 minutes for hourly volume) to absorb late-arriving events. The MERGE ensures existing rows are updated rather than duplicated.

---

## Cost Safety

**Zero paid GCP usage is guaranteed under normal operation** by four mechanisms:

1. **BigQuery load jobs only.** The consumer uses `client.load_table_from_json(...)` exclusively. Streaming inserts (`insert_rows_json` / `insertAll`) are never called. BigQuery load jobs are free; streaming inserts incur a per-GB charge beyond a tiny free quota.

2. **Raw partition expiration: 3 days.** `crypto_raw.trades` is time-partitioned by `trade_time` with `partition_expiration_ms = 259200000` (3 days). Partitions older than 3 days are automatically deleted at no cost.

3. **Mart partition expiration: 7 days.** Both mart tables set `partition_expiration_days = 7`, ensuring mart data is automatically pruned.

4. **Kafka 24-hour retention.** `KAFKA_LOG_RETENTION_HOURS=24` limits Kafka disk usage to roughly 24 hours of raw events.

**Expected daily volume:** Binance produces approximately 30–50 trades/second for BTC+ETH combined, or ~3–4 million trade events per day. Each row is ~200 bytes, giving roughly 600–800 MB/day raw. With 3-day partition expiration, peak storage is ~2 GB — well within BigQuery's 10 GB free storage tier.

---

## Repository Layout

```
crypto-pipeline/
├── README.md
├── .gitignore
├── .env.example
├── .sqlfluff
├── .github/
│   └── workflows/
│       └── ci.yml
├── docker-compose.yml
├── infra/
│   ├── main.tf
│   ├── variables.tf
│   ├── outputs.tf
│   ├── versions.tf
│   └── terraform.tfvars.example
├── producer/
│   ├── Dockerfile
│   ├── producer.py
│   └── requirements.txt
├── consumer/
│   ├── Dockerfile
│   ├── consumer.py
│   ├── schemas.py
│   └── requirements.txt
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── packages.yml
│   └── models/
│       ├── staging/
│       │   ├── _sources.yml
│       │   ├── _staging.yml
│       │   └── stg_trades.sql
│       └── marts/
│           ├── _marts.yml
│           ├── mart_ohlcv.sql
│           └── mart_volume_summary.sql
├── great_expectations/
│   ├── great_expectations.yml
│   ├── expectations/
│   │   ├── raw_trades_suite.json
│   │   └── mart_ohlcv_suite.json
│   └── checkpoints/
│       ├── raw_checkpoint.yml
│       └── mart_checkpoint.yml
└── scripts/
    ├── run_dbt.sh
    └── run_ge.sh
```

---

## Data Flow

### 1. Producer

Connects to Binance's combined WebSocket stream. Each incoming message has shape `{"stream": "btcusdt@trade", "data": {...}}`. The `data` field is extracted and published to Kafka topic `raw_trades` with `key = symbol`. Producer config: `acks=all`, `enable.idempotence=true`, `compression.type=lz4`, `linger.ms=50`.

### 2. Kafka (KRaft)

Single-broker, single-topic buffer. Retains messages for 24 hours. Topic `raw_trades` receives all trade events, partitioned by symbol key.

### 3. Consumer

Polls `raw_trades`, validates each message against the `BinanceTradeEvent` Pydantic model. Invalid messages are logged and skipped — the consumer does not crash or commit their offsets. Valid rows are buffered until 1,000 rows or 30 seconds elapse.

On flush: timestamp fields are converted from milliseconds to UTC `datetime`, `price` and `quantity` are cast to `float`, an `ingested_at` column is added, and the batch is loaded into BigQuery via a load job. Offsets are committed only on success.

### 4. BigQuery raw (`crypto_raw.trades`)

Append-only table partitioned by `DATE(trade_time)` with 3-day expiration. May contain duplicates from Kafka redeliveries.

### 5. dbt (staging + marts)

`stg_trades`: view over raw trades with deduplication via `QUALIFY ROW_NUMBER()`. This is the single idempotency boundary for all downstream models.

`mart_ohlcv`: incremental MERGE, 1-minute OHLCV bars per symbol. 5-minute lookback for late events.

`mart_volume_summary`: incremental MERGE, hourly VWAP and volume per symbol. 65-minute lookback.

### 6. Great Expectations

Runs as a batch process invoked by `scripts/run_ge.sh`. Validates `crypto_raw.trades` (row count, null checks, value ranges, freshness) and `crypto_marts.mart_ohlcv` (OHLCV invariants, uniqueness, freshness). Generates HTML data docs.

---

## Data Models

### `crypto_raw.trades`

| Column | Type | Description |
|---|---|---|
| `trade_id` | INT64 NOT NULL | Binance trade ID |
| `symbol` | STRING NOT NULL | Trading pair (BTCUSDT, ETHUSDT) |
| `price` | FLOAT64 NOT NULL | Execution price |
| `quantity` | FLOAT64 NOT NULL | Quantity in base asset |
| `trade_time` | TIMESTAMP NOT NULL | When the trade executed (UTC) — partition column |
| `event_time` | TIMESTAMP NOT NULL | When the WS event was generated (UTC) |
| `is_buyer_maker` | BOOL NOT NULL | True if buyer was maker |
| `ingested_at` | TIMESTAMP NOT NULL | When the row was loaded into BQ |

### `crypto_marts.mart_ohlcv`

| Column | Type | Description |
|---|---|---|
| `symbol` | STRING | Trading pair |
| `window_start` | TIMESTAMP | Start of 1-minute bar (UTC) — unique key with symbol |
| `open` | FLOAT64 | First trade price in window |
| `high` | FLOAT64 | Highest trade price in window |
| `low` | FLOAT64 | Lowest trade price in window |
| `close` | FLOAT64 | Last trade price in window |
| `volume` | FLOAT64 | Total quantity traded |
| `trade_count` | INT64 | Number of trades |

### `crypto_marts.mart_volume_summary`

| Column | Type | Description |
|---|---|---|
| `symbol` | STRING | Trading pair |
| `hour` | TIMESTAMP | Start of hour bucket (UTC) — unique key with symbol |
| `total_volume` | FLOAT64 | Sum of quantity traded |
| `total_trades` | INT64 | Number of trades |
| `vwap` | FLOAT64 | Volume-weighted average price |

---

## Data Quality

### Division of Labor

| Layer | Tool | What it checks |
|---|---|---|
| Staging / build time | dbt tests | Schema (not_null), uniqueness (trade_id+symbol), accepted values for symbol, OHLCV structural invariants (high >= low, etc.) |
| Raw + mart tables | Great Expectations | Freshness (max trade_time within 15 minutes), value ranges (price 1–1M, quantity > 0), null checks, OHLCV pair comparisons, compound uniqueness, HTML reports |

dbt tests run at `dbt build` time and gate deployment of mart models. Great Expectations runs as a separate batch step (via `run_ge.sh`) and produces browsable HTML data docs in `great_expectations/uncommitted/data_docs/`.

---

## Prerequisites

- **Docker Desktop** (for Kafka, producer, consumer)
- **Python 3.11+** (for dbt and Great Expectations, run locally)
- **GCP account** with BigQuery API enabled
- **OpenTofu 1.8+** (`brew install opentofu` or see [opentofu.org](https://opentofu.org))
- **`gcloud` CLI** authenticated (`gcloud auth application-default login`)
- **Service account JSON key** with `roles/bigquery.dataEditor` on both datasets and `roles/bigquery.jobUser` at project level (created by `tofu apply`)

---

## Getting Started

```bash
# 1. Clone the repository
git clone <repo-url>
cd crypto-pipeline

# 2. Configure environment
cp .env.example .env
# Edit .env: set BQ_PROJECT_ID and GCP_KEY_PATH

# 3. Configure OpenTofu
cp infra/terraform.tfvars.example infra/terraform.tfvars
# Edit infra/terraform.tfvars: set project_id = "your-gcp-project"

# 4. Provision GCP resources
(cd infra && tofu init && tofu apply)
# After apply, create and download a key for the service account printed in outputs:
#   gcloud iam service-accounts keys create sa.json \
#     --iam-account=crypto-pipeline-sa@<project>.iam.gserviceaccount.com
# Update GCP_KEY_PATH in .env to the absolute path of sa.json

# 5. Start the streaming pipeline
docker compose up -d

# 6. Let it run for a few minutes to accumulate trades
# Verify with: docker compose logs -f consumer

# 7. Run dbt transformations
./scripts/run_dbt.sh

# 8. Run Great Expectations validation
./scripts/run_ge.sh

# 9. Open the HTML data docs
open great_expectations/uncommitted/data_docs/local_site/index.html
```

---

## Future Improvements

- **More symbols:** Extend the Binance stream URL and update the `accepted_values` dbt/GE checks to include additional pairs (e.g. `solusdt@trade`).
- **Airflow orchestration:** Replace the manual `./scripts/run_dbt.sh` invocation with an Airflow DAG for scheduled `dbt build` runs with retry logic and alerting.
- **Confluent Schema Registry:** Add Avro schema enforcement at the Kafka level to catch malformed producer payloads before they reach the consumer.

---

## Visualization (Optional)

BigQuery connects natively to [Looker Studio](https://lookerstudio.google.com/) (formerly Data Studio) for free dashboards. Connect a new data source to `crypto_marts.mart_ohlcv` and build candlestick charts, volume histograms, or VWAP trend lines with no additional infrastructure. Looker Studio configuration is not included in this repository.
