"""
Coinbase WebSocket → Kafka producer.

Subscribes to the `matches` channel (completed trades) for configured products,
publishes each match as JSON to the Kafka `trades` topic, and exposes a
Prometheus /metrics endpoint on :8000.
"""
from __future__ import annotations

import asyncio
import json
import signal
import time

import structlog
import websockets
from confluent_kafka import Producer
from prometheus_client import Counter, Gauge, start_http_server

from config import settings

log = structlog.get_logger()

# ── Prometheus metrics ────────────────────────────────────────────────────────
EVENTS_TOTAL = Counter("producer_events_total", "Total trade events published to Kafka")
EVENTS_PER_SEC = Gauge("producer_events_per_second", "Rolling events/sec (last 5s window)")
RECONNECTS_TOTAL = Counter("producer_reconnects_total", "Total WebSocket reconnection attempts")
KAFKA_ERRORS_TOTAL = Counter("producer_kafka_errors_total", "Total Kafka delivery errors")

# ── Kafka producer ────────────────────────────────────────────────────────────
_kafka_producer = Producer(
    {
        "bootstrap.servers": settings.kafka_broker,
        "linger.ms": 5,          # small batching window for throughput
        "compression.type": "lz4",
        "acks": "1",             # leader ack only — tolerable for market data
    }
)


def _delivery_report(err, msg):
    if err:
        KAFKA_ERRORS_TOTAL.inc()
        log.error("kafka_delivery_error", error=str(err), topic=msg.topic())


def _publish(event: dict) -> None:
    payload = json.dumps(event, separators=(",", ":")).encode()
    _kafka_producer.produce(
        settings.kafka_topic_trades,
        key=str(event.get("trade_id", "")).encode(),
        value=payload,
        on_delivery=_delivery_report,
    )
    _kafka_producer.poll(0)  # trigger delivery callbacks without blocking
    EVENTS_TOTAL.inc()


# ── Events-per-second rolling window ────────────────────────────────────────

class _RateTracker:
    """Tracks event count over a 5-second sliding window."""

    _window = 5

    def __init__(self):
        self._count = 0
        self._last_reset = time.monotonic()

    def tick(self):
        self._count += 1
        now = time.monotonic()
        elapsed = now - self._last_reset
        if elapsed >= self._window:
            EVENTS_PER_SEC.set(self._count / elapsed)
            self._count = 0
            self._last_reset = now


_rate = _RateTracker()

# ── WebSocket subscription message ───────────────────────────────────────────

def _subscribe_msg() -> str:
    return json.dumps(
        {
            "type": "subscribe",
            "product_ids": settings.ws_products,
            "channels": ["matches"],
        }
    )


# ── Core async loop ──────────────────────────────────────────────────────────

async def _run(stop_event: asyncio.Event) -> None:
    backoff = settings.backoff_initial

    while not stop_event.is_set():
        try:
            log.info("ws_connecting", url=settings.ws_url, products=settings.ws_products)
            async with websockets.connect(
                settings.ws_url,
                ping_interval=20,
                ping_timeout=10,
                close_timeout=5,
            ) as ws:
                await ws.send(_subscribe_msg())
                log.info("ws_subscribed")
                backoff = settings.backoff_initial  # reset on successful connect

                async for raw in ws:
                    if stop_event.is_set():
                        break
                    try:
                        event = json.loads(raw)
                    except json.JSONDecodeError:
                        log.warning("json_parse_error", raw=raw[:120])
                        continue

                    if event.get("type") != "match":
                        continue

                    _publish(event)
                    _rate.tick()

        except asyncio.CancelledError:
            break
        except Exception as exc:
            if stop_event.is_set():
                break
            RECONNECTS_TOTAL.inc()
            log.warning(
                "ws_disconnected",
                error=str(exc),
                reconnect_in=backoff,
            )
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=backoff)
            except asyncio.TimeoutError:
                pass
            backoff = min(backoff * settings.backoff_multiplier, settings.backoff_max)

    _kafka_producer.flush(timeout=10)
    log.info("producer_shutdown_complete")


# ── Entry point ───────────────────────────────────────────────────────────────

def main() -> None:
    structlog.configure(
        processors=[
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.dev.ConsoleRenderer(),
        ]
    )

    log.info("starting_metrics_server", port=settings.metrics_port)
    start_http_server(settings.metrics_port)

    loop = asyncio.new_event_loop()
    stop_event = asyncio.Event()

    def _handle_signal():
        log.info("shutdown_signal_received")
        loop.call_soon_threadsafe(stop_event.set)

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _handle_signal)

    loop.run_until_complete(_run(stop_event))
    loop.close()


if __name__ == "__main__":
    main()
