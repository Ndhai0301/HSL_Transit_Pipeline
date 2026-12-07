"""Turn one MQTT message into one Kafka record (see docs/bridge_design.md).

Pure logic: no network, no clock, no Kafka client. The caller passes
received_at, so the same input always gives the same output and tests need
neither MQTT nor Kafka.
"""

import base64
import json
from dataclasses import dataclass
from datetime import UTC, datetime

RAW_TOPIC = "hfp.raw"
DLQ_TOPIC = "hfp.dlq"

# /hfp/v2/journey/ongoing/vp/tram/0040/00620/2015/2/Itäkeskus (M)/17:01/...
#  0  1   2      3       4     5  6    7     8
_PREFIX = ("", "hfp", "v2")
_OPER, _VEH = 7, 8


@dataclass(frozen=True)
class KafkaRecord:
    topic: str  # Kafka topic: RAW_TOPIC or DLQ_TOPIC
    key: bytes | None  # b"40/620"; None for DLQ records
    value: bytes  # UTF-8 JSON envelope
    error: str | None = None  # why it went to the DLQ; None for hfp.raw


def _is_ascii_number(s: str) -> bool:
    # str.isdigit() alone accepts "²" or "٤", which int() then rejects or misreads
    return s.isascii() and s.isdigit()


def vehicle_key(mqtt_topic: str) -> str | None:
    """Return "oper/veh" with leading zeros stripped, or None if the topic is malformed."""
    parts = mqtt_topic.split("/")
    if len(parts) <= _VEH or tuple(parts[:3]) != _PREFIX:
        return None
    oper, veh = parts[_OPER], parts[_VEH]
    if not (_is_ascii_number(oper) and _is_ascii_number(veh)):
        return None
    return f"{int(oper)}/{int(veh)}"  # "0040", "00620" -> "40/620"


def _envelope(
    mqtt_topic: str, payload: str, received_at: datetime, **extra: str
) -> bytes:
    # Same layout and json.dumps settings as bridge/capture_sample.py, so Phase 1
    # tools and tests/fixtures read Kafka values unchanged.
    body = {
        "topic": mqtt_topic,
        "payload": payload,
        "received_at": received_at.astimezone(UTC).isoformat(timespec="milliseconds"),
        **extra,
    }
    return json.dumps(body, ensure_ascii=False).encode("utf-8")


def build_record(mqtt_topic: str, payload: bytes, received_at: datetime) -> KafkaRecord:
    """Map one MQTT message to the Kafka record to send.

    Only the envelope is checked (topic shape, UTF-8). The payload is never parsed:
    broken JSON still goes to hfp.raw, and Spark deals with it.
    """
    if received_at.tzinfo is None:
        # Programming error, not bad data: fail loudly instead of writing a wrong time.
        raise ValueError("received_at must be timezone-aware (UTC)")

    try:
        text = payload.decode("utf-8")
    except UnicodeDecodeError:
        b64 = base64.b64encode(payload).decode("ascii")
        return KafkaRecord(
            DLQ_TOPIC,
            None,
            _envelope(mqtt_topic, b64, received_at, error="bad_encoding"),
            "bad_encoding",
        )

    key = vehicle_key(mqtt_topic)
    if key is None:
        return KafkaRecord(
            DLQ_TOPIC,
            None,
            _envelope(mqtt_topic, text, received_at, error="bad_topic"),
            "bad_topic",
        )

    return KafkaRecord(
        RAW_TOPIC, key.encode("utf-8"), _envelope(mqtt_topic, text, received_at)
    )
