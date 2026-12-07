"""Unit tests for bridge/producer.py with a fake producer (no Kafka needed)."""

from datetime import UTC, datetime

from bridge.producer import KafkaSink
from bridge.record import build_record

T0 = datetime(2026, 12, 7, 5, 0, tzinfo=UTC)
RECORD = build_record("/hfp/v2/journey/ongoing/vp/tram/0040/00603", b"{}", T0)


class FakeMsg:
    def __init__(self, topic):
        self._topic = topic

    def topic(self):
        return self._topic


class FakeProducer:
    """Mimics confluent_kafka.Producer: callbacks run only inside poll()/flush()."""

    def __init__(self, buffer_errors=0, delivery_error=None):
        self.buffer_errors = buffer_errors  # how many produce() calls raise BufferError
        self.delivery_error = delivery_error
        self.sent = []
        self._waiting = []

    def produce(self, topic, value, key, on_delivery):
        if self.buffer_errors:
            self.buffer_errors -= 1
            raise BufferError("Local: Queue full")
        self.sent.append((topic, key, value))
        self._waiting.append((on_delivery, topic))

    def poll(self, timeout=0):
        waiting, self._waiting = self._waiting, []
        for callback, topic in waiting:
            callback(self.delivery_error, FakeMsg(topic))
        return len(waiting)

    def flush(self, timeout=None):
        self.poll()
        return 0

    def __len__(self):
        return len(self._waiting)


def test_send_delivers_and_counts():
    fake = FakeProducer()
    sink = KafkaSink(fake)
    assert sink.send(RECORD)
    assert fake.sent == [("hfp.raw", b"40/603", RECORD.value)]
    assert (sink.stats.queued, sink.stats.delivered) == (1, 1)
    assert sink.stats.by_topic == {"hfp.raw": 1}


def test_queue_full_once_is_retried():
    sink = KafkaSink(FakeProducer(buffer_errors=1))
    assert sink.send(RECORD)
    assert (sink.stats.delivered, sink.stats.dropped_queue_full) == (1, 0)


def test_queue_full_twice_drops_and_does_not_raise():
    sink = KafkaSink(FakeProducer(buffer_errors=2))
    assert not sink.send(RECORD)
    assert (sink.stats.queued, sink.stats.dropped_queue_full) == (0, 1)


def test_delivery_error_is_counted_with_reason():
    sink = KafkaSink(FakeProducer(delivery_error="Local: Message timed out"))
    sink.send(RECORD)
    assert (sink.stats.delivered, sink.stats.failed) == (0, 1)
    assert sink.last_error == "hfp.raw: Local: Message timed out"