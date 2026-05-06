"""Binance WebSocket → Kafka producer.

Connects to the Binance combined trade stream for BTCUSDT and ETHUSDT,
unwraps each message, and publishes the trade event to Kafka topic `raw_trades`.
Auto-reconnects on disconnect. Shuts down cleanly on SIGINT / SIGTERM.
"""

import json
import logging
import os
import signal
import sys

import websocket
from confluent_kafka import Producer, KafkaException

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger(__name__)

STREAM_URL = (
    "wss://stream.binance.com:9443/stream"
    "?streams=btcusdt@trade/ethusdt@trade"
)

KAFKA_BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
KAFKA_TOPIC = os.environ["KAFKA_TOPIC"]

_producer: Producer | None = None
_shutdown = False


def _delivery_report(err: Exception | None, msg: object) -> None:
    if err:
        logger.error("Delivery failed for key=%s: %s", msg.key(), err)


def get_producer() -> Producer:
    global _producer
    if _producer is None:
        config = {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "lz4",
            "linger.ms": 50,
        }
        _producer = Producer(config)
        logger.info("Kafka producer created (bootstrap=%s)", KAFKA_BOOTSTRAP_SERVERS)
    return _producer


def on_message(ws: websocket.WebSocketApp, raw: str) -> None:
    try:
        envelope = json.loads(raw)
        data = envelope.get("data", envelope)
        symbol: str = data.get("s", "UNKNOWN")
        payload = json.dumps(data).encode("utf-8")
        get_producer().produce(
            topic=KAFKA_TOPIC,
            key=symbol.encode("utf-8"),
            value=payload,
            callback=_delivery_report,
        )
        get_producer().poll(0)
    except (json.JSONDecodeError, KafkaException) as exc:
        logger.warning("Failed to process/publish message: %s", exc)


def on_error(ws: websocket.WebSocketApp, error: Exception) -> None:
    logger.error("WebSocket error: %s", error)


def on_close(
    ws: websocket.WebSocketApp,
    close_status_code: int | None,
    close_msg: str | None,
) -> None:
    logger.warning(
        "WebSocket closed (status=%s, msg=%s). Will reconnect.",
        close_status_code,
        close_msg,
    )


def on_open(ws: websocket.WebSocketApp) -> None:
    logger.info("WebSocket connection opened to %s", STREAM_URL)


def _handle_signal(signum: int, frame: object) -> None:
    global _shutdown
    logger.info("Received signal %s — initiating shutdown.", signum)
    _shutdown = True


def main() -> None:
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    ws_app = websocket.WebSocketApp(
        STREAM_URL,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
    )

    logger.info("Starting WebSocket stream (reconnect backoff=5s) …")
    try:
        ws_app.run_forever(reconnect=5)
    finally:
        if _producer is not None:
            logger.info("Flushing Kafka producer …")
            _producer.flush()
            logger.info("Producer flushed. Exiting.")
        sys.exit(0)


if __name__ == "__main__":
    main()
