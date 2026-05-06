"""Kafka → BigQuery consumer.

Polls `raw_trades`, validates each message with Pydantic, buffers rows, and
loads batches into BigQuery via load jobs (never streaming inserts).
Manual offset commits: committed only after a successful BQ load.
Shuts down cleanly on SIGINT / SIGTERM, flushing remaining buffer.
"""

import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Consumer, KafkaException, KafkaError
from google.cloud import bigquery
from google.cloud.bigquery import LoadJobConfig, WriteDisposition
from pydantic import ValidationError

from schemas import BinanceTradeEvent

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger(__name__)

# --- Config from environment ---
KAFKA_BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
KAFKA_TOPIC = os.environ["KAFKA_TOPIC"]
BQ_PROJECT_ID = os.environ["BQ_PROJECT_ID"]
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "1000"))
BATCH_INTERVAL_SECONDS = float(os.environ.get("BATCH_INTERVAL_SECONDS", "30"))

BQ_TABLE = f"{BQ_PROJECT_ID}.crypto_raw.trades"

_shutdown = False


def _handle_signal(signum: int, frame: object) -> None:
    global _shutdown
    logger.info("Received signal %s — initiating shutdown.", signum)
    _shutdown = True


def _ms_to_utc(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc)


def _to_bq_row(event: BinanceTradeEvent) -> dict[str, Any]:
    return {
        "trade_id": event.t,
        "symbol": event.s,
        "price": float(event.p),
        "quantity": float(event.q),
        "trade_time": _ms_to_utc(event.T).isoformat(),
        "event_time": _ms_to_utc(event.E).isoformat(),
        "is_buyer_maker": event.m,
        "ingested_at": datetime.now(tz=timezone.utc).isoformat(),
    }


def _load_to_bq(client: bigquery.Client, rows: list[dict[str, Any]]) -> None:
    job_config = LoadJobConfig(
        write_disposition=WriteDisposition.WRITE_APPEND,
        schema_update_options=[],
    )
    job = client.load_table_from_json(rows, BQ_TABLE, job_config=job_config)
    job.result()  # blocks until complete; raises on failure
    logger.info("Loaded %d rows into %s (job=%s)", len(rows), BQ_TABLE, job.job_id)


def run() -> None:
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    bq_client = bigquery.Client(project=BQ_PROJECT_ID)

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": "crypto-consumer",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "session.timeout.ms": 10000,
        }
    )
    consumer.subscribe([KAFKA_TOPIC])
    logger.info(
        "Consumer subscribed to %s (bootstrap=%s)", KAFKA_TOPIC, KAFKA_BOOTSTRAP_SERVERS
    )

    buffer: list[dict[str, Any]] = []
    last_flush = time.monotonic()

    try:
        while not _shutdown:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                pass  # no message within timeout
            elif msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    pass  # end of partition — normal
                else:
                    raise KafkaException(msg.error())
            else:
                raw_value = msg.value()
                try:
                    payload = json.loads(raw_value)
                    event = BinanceTradeEvent.model_validate(payload)
                    buffer.append(_to_bq_row(event))
                except (json.JSONDecodeError, ValidationError) as exc:
                    logger.warning(
                        "Skipping invalid message (offset=%s): %s | payload=%.200s",
                        msg.offset(),
                        exc,
                        raw_value,
                    )
                    continue

            elapsed = time.monotonic() - last_flush
            should_flush = len(buffer) >= BATCH_SIZE or (
                buffer and elapsed >= BATCH_INTERVAL_SECONDS
            )

            if should_flush:
                _flush(consumer, bq_client, buffer)
                buffer = []
                last_flush = time.monotonic()

    finally:
        logger.info("Shutdown: flushing remaining %d rows …", len(buffer))
        if buffer:
            _flush(consumer, bq_client, buffer)
        consumer.close()
        logger.info("Consumer closed.")


def _flush(
    consumer: Consumer,
    bq_client: bigquery.Client,
    rows: list[dict[str, Any]],
) -> None:
    if not rows:
        return
    try:
        _load_to_bq(bq_client, rows)
        consumer.commit(asynchronous=False)
        logger.info("Offsets committed after successful load of %d rows.", len(rows))
    except Exception as exc:
        logger.error(
            "BQ load failed for batch of %d rows — offsets NOT committed: %s",
            len(rows),
            exc,
        )
        time.sleep(5)


if __name__ == "__main__":
    run()
