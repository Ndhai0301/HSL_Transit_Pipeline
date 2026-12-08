"""Unit tests for bridge/producer.py with a fake producer (no Kafka needed)."""

import logging
from datetime import UTC, datetime

from bridge.producer import KafkaSink, RateLimitFilter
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


# --- RateLimitFilter: librdkafka log spam while Kafka is down ----------------


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def _rec(msg, *args):
    return logging.LogRecord(
        "bridge.kafka", logging.ERROR, __file__, 0, msg, args, None
    )


REFUSED = (
    "FAIL [p] Connect to ipv4#127.0.0.1:9092 failed: Connection refused (after {}ms)"
)


def test_rate_limit_hides_repeats_that_differ_only_in_numbers():
    clock = FakeClock()
    f = RateLimitFilter(interval_s=60, clock=clock)
    assert f.filter(_rec(REFUSED.format(1)))
    clock.now = 1
    assert not f.filter(_rec(REFUSED.format(3)))
    clock.now = 2
    assert not f.filter(_rec(REFUSED.format(41)))


def test_rate_limit_shows_again_after_interval_with_hidden_count():
    clock = FakeClock()
    f = RateLimitFilter(interval_s=60, clock=clock)
    f.filter(_rec(REFUSED.format(1)))
    for t in range(1, 6):
        clock.now = t
        f.filter(_rec(REFUSED.format(t)))
    clock.now = 60
    record = _rec(REFUSED.format(7))
    assert f.filter(record)
    assert record.getMessage().endswith("(+5 similar hidden)")


def test_rate_limit_keeps_different_messages_apart():
    f = RateLimitFilter(interval_s=60, clock=FakeClock())
    assert f.filter(_rec(REFUSED.format(1)))
    assert f.filter(_rec("FAIL [p] Disconnected: connection reset by peer (after 2ms)"))


def test_rate_limit_formats_logger_style_args():
    # confluent_kafka calls logger.log(level, "%s [%s] %s", fac, name, text)
    clock = FakeClock()
    f = RateLimitFilter(interval_s=60, clock=clock)
    f.filter(_rec("%s [%s] %s", "FAIL", "p#1", "refused (after 1ms)"))
    assert not f.filter(_rec("%s [%s] %s", "FAIL", "p#1", "refused (after 9ms)"))
    clock.now = 61
    record = _rec("%s [%s] %s", "FAIL", "p#1", "refused (after 2ms)")
    assert f.filter(record)
    assert record.getMessage() == "FAIL [p#1] refused (after 2ms) (+1 similar hidden)"
