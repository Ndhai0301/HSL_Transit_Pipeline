"""Kafka side of the bridge: a thin wrapper around confluent_kafka.Producer.

produce() does not block: it appends the record to librdkafka's in-memory queue
and returns at once; a background thread batches, compresses and sends.
Delivery results come back through callbacks, which run only inside poll()
or flush(). That is why send() calls poll(0) every time.
"""

import os
from collections import Counter
from dataclasses import dataclass, field

from confluent_kafka import Producer

from bridge.record import KafkaRecord

DEFAULT_BOOTSTRAP = "localhost:9092"  # host listener; inside compose use kafka:29092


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


def sink_from_env() -> KafkaSink:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", DEFAULT_BOOTSTRAP)
    return KafkaSink(Producer(producer_config(bootstrap)), bootstrap)
