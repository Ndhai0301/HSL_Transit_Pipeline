"""HFP bridge: MQTT (mqtt.hsl.fi) -> Kafka (hfp.raw / hfp.dlq).

See docs/bridge_design.md. The client-lag experiment (2026-12-07) showed the
lag came from network stalls, not from processing (CPU ~2%), so records are
produced directly inside on_message: build_record() is pure string work and
KafkaSink.send() only appends to librdkafka's in-memory queue.

Threads:
- paho network thread: on_connect / on_disconnect / on_message, and every
  KafkaSink.send() call (the sink is used from this thread only while running)
- main thread: logs stats every 30 s, waits for Ctrl+C / SIGTERM, then stops
  MQTT first and flushes Kafka last, so nothing queued is lost on shutdown

Usage: python -m bridge.main
Env:   KAFKA_BOOTSTRAP (default localhost:9092)
"""

import json
import logging
import signal
import ssl
import statistics
import threading
import time
from datetime import UTC, datetime

import paho.mqtt.client as mqtt

from bridge.producer import sink_from_env
from bridge.record import DLQ_TOPIC, build_record

MQTT_HOST, MQTT_PORT = "mqtt.hsl.fi", 8883
MQTT_TOPICS = [(f"/hfp/v2/journey/ongoing/{e}/tram/#", 0) for e in ("vp", "arr", "dep")]
STATS_INTERVAL_S = 30
SAMPLE_EVERY = 100  # parse 1 in N payloads to measure lateness; keeps on_message cheap
STALL_WARN_S = 10  # warn when connected but silent this long (network stall)
FLUSH_TIMEOUT_S = 15

log = logging.getLogger("bridge")


class Bridge:
    def __init__(self, sink) -> None:
        self.sink = sink
        self.received = 0
        self.callback_errors = 0
        self.disconnects = 0
        self.connected = False
        self.disconnected_at: float | None = None
        self.last_message_at = time.monotonic()
        self.lags: list[float] = []
        self.stopping = threading.Event()

    # --- MQTT callbacks: run in paho's network thread --------------------------

    def on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            log.error("connect refused: %s", reason_code)
            return
        self.connected = True
        client.subscribe(MQTT_TOPICS)  # here, so a reconnect subscribes again
        if self.disconnected_at is None:
            log.info(
                "connected to %s:%d, subscribed to %d topics",
                MQTT_HOST,
                MQTT_PORT,
                len(MQTT_TOPICS),
            )
        else:
            gap = time.monotonic() - self.disconnected_at
            # QoS 0: the broker keeps nothing for us, this gap is lost for good
            log.warning("reconnected after %.1f s; messages in that gap are lost", gap)
            self.disconnected_at = None

    def on_disconnect(self, client, userdata, flags, reason_code, properties):
        was_connected, self.connected = self.connected, False
        if self.stopping.is_set():
            return  # our own shutdown
        if not was_connected:
            # paho can call this twice for one drop (e.g. "Keep alive timeout":
            # once from the keep-alive check, once when the socket closes).
            # Count the drop once; disconnected_at keeps the first time.
            return
        self.disconnects += 1
        self.disconnected_at = time.monotonic()
        log.warning("disconnected: %s (reconnecting automatically)", reason_code)

    def on_message(self, client, userdata, msg):
        received_at = datetime.now(UTC)  # first thing, as close to arrival as possible
        self.received += 1
        self.last_message_at = time.monotonic()
        try:
            self.sink.send(build_record(msg.topic, msg.payload, received_at))
            if self.received % SAMPLE_EVERY == 0:
                self._sample_lag(msg.payload, received_at)
        except Exception:
            # One bad message must never kill the network thread (it would stop
            # the bridge silently). Log the first few with a traceback.
            self.callback_errors += 1
            if self.callback_errors <= 5:
                log.exception("error handling message on %s", msg.topic)

    def _sample_lag(self, payload: bytes, received_at: datetime) -> None:
        try:
            body = json.loads(payload)
            tst = next(iter(body.values()))["tst"]
            self.lags.append(
                (received_at - datetime.fromisoformat(tst)).total_seconds()
            )
        except (ValueError, KeyError, TypeError, AttributeError, StopIteration):
            pass  # only a sample; bad payloads are Spark's business

    # --- Stats: run in the main thread ------------------------------------------

    def report(self, dt: float, prev: dict) -> dict:
        s = self.sink.stats
        lags, self.lags = self.lags, []  # swap, not clear: the other thread appends
        lag = (
            f"lag p50={statistics.median(lags):5.2f}s max={max(lags):6.2f}s"
            if lags
            else "lag n/a"
        )
        log.info(
            "rate=%6.1f msg/s  delivered=%6.1f/s  pending=%5d  failed=%d  dropped=%d  "
            "dlq=%d  disc=%d  %s",
            (self.received - prev["received"]) / dt,
            (s.delivered - prev["delivered"]) / dt,
            self.sink.pending(),
            s.failed,
            s.dropped_queue_full,
            s.by_topic[DLQ_TOPIC],
            self.disconnects,
            lag,
        )
        if s.failed > prev["failed"]:
            log.warning("Kafka delivery failures, last: %s", self.sink.last_error)
        silent = time.monotonic() - self.last_message_at
        if self.connected and silent > STALL_WARN_S:
            log.warning("connected but no message for %.0f s (network stall?)", silent)
        return {"received": self.received, "delivered": s.delivered, "failed": s.failed}


def main() -> None:
    logging.Formatter.converter = time.gmtime  # log times in UTC, like the data
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)sZ %(levelname)-7s %(message)s"
    )

    sink = sink_from_env()
    bridge = Bridge(sink)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.tls_set(cert_reqs=ssl.CERT_REQUIRED)
    client.reconnect_delay_set(min_delay=1, max_delay=30)  # backoff 1, 2, 4 ... 30 s
    client.on_connect = bridge.on_connect
    client.on_disconnect = bridge.on_disconnect
    client.on_message = bridge.on_message

    # Ctrl+C (SIGINT) and `docker stop` / systemd (SIGTERM) both mean: stop cleanly
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: bridge.stopping.set())

    # connect_async: if the network is down at start, the loop keeps retrying
    # instead of the program crashing
    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()
    log.info(
        "bridge started, Kafka %s, stats every %d s, Ctrl+C to stop",
        sink.bootstrap,
        STATS_INTERVAL_S,
    )

    prev = {"received": 0, "delivered": 0, "failed": 0}
    last = time.monotonic()
    while not bridge.stopping.wait(STATS_INTERVAL_S):
        now = time.monotonic()
        prev = bridge.report(now - last, prev)
        last = now

    # Shutdown order matters: stop the input first, then drain the output
    log.info("stopping: closing MQTT, then flushing Kafka (max %d s)", FLUSH_TIMEOUT_S)
    client.disconnect()
    client.loop_stop()
    left = sink.flush(FLUSH_TIMEOUT_S)

    s = sink.stats
    log.info(
        "received=%d queued=%d delivered=%d (raw=%d dlq=%d) failed=%d dropped=%d "
        "still_pending=%d callback_errors=%d disconnects=%d",
        bridge.received,
        s.queued,
        s.delivered,
        s.by_topic["hfp.raw"],
        s.by_topic[DLQ_TOPIC],
        s.failed,
        s.dropped_queue_full,
        left,
        bridge.callback_errors,
        bridge.disconnects,
    )


if __name__ == "__main__":
    main()
