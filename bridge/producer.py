"""Kafka side of the bridge: a thin wrapper around confluent_kafka.Producer.

produce() does not block: it appends the record to librdkafka's in-memory queue
and returns at once; a background thread batches, compresses and sends.
Delivery results come back through callbacks, which run only inside poll()
or flush(). That is why send() calls poll(0) every time.

librdkafka's own log lines (connection errors etc.) are routed into Python
logging, also served by poll(), and rate-limited: while Kafka is down it logs
every reconnect attempt, up to ~20 lines/s.
"""

import logging
import os
import re
import time
from collections import Counter
from dataclasses import dataclass, field

from confluent_kafka import Producer

from bridge.record import KafkaRecord

DEFAULT_BOOTSTRAP = "localhost:9092"  # host listener; inside compose use kafka:29092
KAFKA_LOG_EVERY_S = 60  # show each kind of librdkafka message at most once per minute


def producer_config(bootstrap: str) -> dict:
    return {
        "bootstrap.servers": bootstrap,
        "client.id": "hfp-bridge",
        # Retries never create duplicates or reorder messages within a partition.
        # Requires (and sets) acks=all; stated explicitly for the reader.
        "enable.idempotence": True,
        "acks": "all",
        # ~530 B JSON envelopes, 4 copies of every VP: compresses very well, cheap on CPU
        "compression.type": "lz4",
        # Wait up to 50 ms to fill a batch: fewer, bigger requests; latency is irrelevant here
        "linger.ms": 50,
        # Cap the in-memory queue at 64 MB (default 1 GB): at ~250 KB/s that still
        # covers ~4 minutes of Kafka being down, without eating the machine's RAM
        "queue.buffering.max.kbytes": 65536,
        # Give up on a message after 2 minutes: it is counted as failed, not kept forever
        "message.timeout.ms": 120_000,
    }


@dataclass
class SinkStats:
    queued: int = 0  # accepted by produce()
    delivered: int = 0  # confirmed by the broker
    failed: int = 0  # delivery error (e.g. timeout while Kafka was down)
    dropped_queue_full: int = 0  # produce() refused: local queue full
    by_topic: Counter = field(default_factory=Counter)  # delivered per Kafka topic


class KafkaSink:
    """Send KafkaRecords and keep counters. Not thread-safe: call from one thread."""

    def __init__(self, producer, bootstrap: str = "?") -> None:
        # Producer is passed in (not created here) so tests can use a fake one
        self._producer = producer
        self.stats = SinkStats()
        self.bootstrap = bootstrap
        self.last_error: str | None = None

    def send(self, record: KafkaRecord) -> bool:
        """Queue one record. Returns False if it had to be dropped."""
        try:
            self._produce(record)
        except BufferError:
            # Local queue full (Kafka slow or down). Serve callbacks briefly so the
            # queue can drain, then retry once. Blocks the caller for at most 0.1 s.
            self._producer.poll(0.1)
            try:
                self._produce(record)
            except BufferError:
                self.stats.dropped_queue_full += 1
                return False
        self.stats.queued += 1
        self._producer.poll(0)  # run delivery callbacks that are ready; never waits
        return True

    def _produce(self, record: KafkaRecord) -> None:
        self._producer.produce(
            record.topic,
            value=record.value,
            key=record.key,
            on_delivery=self._on_delivery,
        )

    def _on_delivery(self, err, msg) -> None:
        if err is None:
            self.stats.delivered += 1
            self.stats.by_topic[msg.topic()] += 1
        else:
            self.stats.failed += 1
            self.last_error = f"{msg.topic()}: {err}"

    def pending(self) -> int:
        """Records queued locally, not yet confirmed by the broker."""
        return len(self._producer)

    def flush(self, timeout: float = 10.0) -> int:
        """Wait for outstanding deliveries. Returns how many are still pending."""
        return self._producer.flush(timeout)


class RateLimitFilter(logging.Filter):
    """Let each kind of message through at most once per interval.

    "Kind" = the message with every number replaced, so "after 3ms" and
    "after 41ms" count as the same line. The next line of a kind that gets
    through says how many were hidden since the last one.
    """

    _NUMBERS = re.compile(r"\d+")

    def __init__(self, interval_s: float = KAFKA_LOG_EVERY_S, clock=time.monotonic):
        super().__init__()
        self.interval_s = interval_s
        self._clock = clock  # injectable so tests need not sleep
        self._last_shown: dict[str, float] = {}
        self._hidden: Counter = Counter()

    def filter(self, record: logging.LogRecord) -> bool:
        text = record.getMessage()
        kind = self._NUMBERS.sub("N", text)
        now = self._clock()
        last = self._last_shown.get(kind)
        if last is not None and now - last < self.interval_s:
            self._hidden[kind] += 1
            return False
        self._last_shown[kind] = now
        hidden = self._hidden.pop(kind, 0)
        if hidden:
            record.msg, record.args = f"{text} (+{hidden} similar hidden)", ()
        return True


def kafka_logger() -> logging.Logger:
    log = logging.getLogger("bridge.kafka")
    if not any(isinstance(f, RateLimitFilter) for f in log.filters):
        log.addFilter(RateLimitFilter())
    return log


def sink_from_env() -> KafkaSink:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", DEFAULT_BOOTSTRAP)
    # "logger": librdkafka logs go to Python logging (same format, UTC times)
    # instead of raw "%4|...|FAIL|..." lines on stderr
    config = {**producer_config(bootstrap), "logger": kafka_logger()}
    return KafkaSink(Producer(config), bootstrap)
