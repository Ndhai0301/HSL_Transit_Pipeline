"""Unit tests for bridge/record.py, using the real messages in tests/fixtures/.

Line numbers refer to tests/fixtures/README.md.
"""

import base64
import json
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

from bridge.record import DLQ_TOPIC, RAW_TOPIC, build_record, vehicle_key

FIXTURES = Path(__file__).parent / "fixtures"
VP_FILE = "hfp_vp_sample.txt"
ARRDEP_FILE = "hfp_arrdep_sample.txt"
GOOD_TOPIC = (
    "/hfp/v2/journey/ongoing/vp/tram/0040/00620/2015/2/"
    "Itäkeskus (M)/17:01/2118404/4/60;24/28/11/86"
)
T0 = datetime(2026, 11, 25, 15, 18, 33, 747000, tzinfo=UTC)


def load(name: str) -> list[dict]:
    """All envelopes of one fixture file; index 0 = README line 1."""
    with open(FIXTURES / name, encoding="utf-8") as f:
        return [json.loads(line) for line in f]


def replay(env: dict):
    """Feed a captured envelope back through build_record, like the bridge would."""
    return build_record(
        env["topic"],
        env["payload"].encode("utf-8"),
        datetime.fromisoformat(env["received_at"]),
    )


ALL_LINES = [
    pytest.param(env, id=f"{name}:{i}")
    for name in (VP_FILE, ARRDEP_FILE)
    for i, env in enumerate(load(name), start=1)
]


# --- Happy path: every real message ---------------------------------------------


@pytest.mark.parametrize("env", ALL_LINES)
def test_every_fixture_goes_to_raw_with_identical_envelope(env):
    record = replay(env)
    assert record.topic == RAW_TOPIC
    assert record.error is None
    # The Kafka value is the Phase 1 format: Phase 1 tools and Spark read both.
    assert json.loads(record.value) == env


def test_key_is_oper_slash_veh_without_leading_zeros():
    vp, arrdep = load(VP_FILE), load(ARRDEP_FILE)
    assert replay(vp[0]).key == b"40/445"  # VP line 1
    assert replay(arrdep[0]).key == b"40/632"  # ARR/DEP line 1


def test_four_copies_of_one_vp_share_a_key():
    # VP lines 1-4: same message 4 times -> same partition; dedup is Spark's job
    keys = {replay(env).key for env in load(VP_FILE)[0:4]}
    assert keys == {b"40/445"}


def test_vp_and_arrdep_of_one_vehicle_share_a_key():
    topic = "/hfp/v2/journey/ongoing/{}/tram/0040/00632/1011/1/X/15:41/1/5/60;24/1/2/3"
    keys = {build_record(topic.format(e), b"{}", T0).key for e in ("vp", "arr", "dep")}
    assert keys == {b"40/632"}


def test_broken_payload_json_still_goes_to_raw():
    # VP line 17: payload cut after 120 chars. The bridge never parses it.
    env = load(VP_FILE)[16]
    with pytest.raises(json.JSONDecodeError):
        json.loads(env["payload"])
    assert replay(env).topic == RAW_TOPIC


def test_non_revenue_route_is_not_special():
    # VP line 14: route 1009TX, not in GTFS -> still a normal record
    assert replay(load(VP_FILE)[13]).topic == RAW_TOPIC


# --- Envelope format -------------------------------------------------------------


def test_non_ascii_kept_as_utf8_not_escaped():
    value = build_record(GOOD_TOPIC, b"{}", T0).value
    assert "Itäkeskus".encode() in value
    assert b"\\u00e4" not in value


def test_received_at_is_utc_with_milliseconds():
    value = json.loads(build_record(GOOD_TOPIC, b"{}", T0).value)
    assert value["received_at"] == "2026-11-25T15:18:33.747+00:00"


def test_received_at_in_other_zone_is_converted_to_utc():
    helsinki = T0.astimezone(timezone(timedelta(hours=2)))  # same instant, 17:18 local
    value = json.loads(build_record(GOOD_TOPIC, b"{}", helsinki).value)
    assert value["received_at"] == "2026-11-25T15:18:33.747+00:00"


def test_naive_received_at_is_a_programming_error():
    with pytest.raises(ValueError, match="timezone-aware"):
        build_record(GOOD_TOPIC, b"{}", datetime(2026, 11, 25, 15, 18, 33))


# --- Dead-letter queue -----------------------------------------------------------


BAD_TOPICS = [
    pytest.param("", id="empty"),
    pytest.param("/hfp/v2", id="too-short"),
    pytest.param("hfp/v2/journey/ongoing/vp/tram/0040/00620", id="no-leading-slash"),
    pytest.param("/hfp/v1/journey/ongoing/vp/tram/0040/00620", id="wrong-version"),
    pytest.param("/hfp/v2/journey/ongoing/vp/tram/0040", id="veh-missing"),
    pytest.param("/hfp/v2/journey/ongoing/vp/tram/0040/", id="veh-empty"),
    pytest.param("/hfp/v2/journey/ongoing/vp/tram/abc/00620", id="oper-not-number"),
    pytest.param("/hfp/v2/journey/ongoing/vp/tram/-1/00620", id="negative"),
    pytest.param("/hfp/v2/journey/ongoing/vp/tram/0040/²", id="superscript-digit"),
    pytest.param("/hfp/v2/journey/ongoing/vp/tram/٤٠/00620", id="arabic-indic-digits"),
]


@pytest.mark.parametrize("topic", BAD_TOPICS)
def test_vehicle_key_rejects_malformed_topics(topic):
    assert vehicle_key(topic) is None


@pytest.mark.parametrize("topic", BAD_TOPICS)
def test_bad_topic_goes_to_dlq_with_payload_kept(topic):
    record = build_record(topic, b'{"VP":{}}', T0)
    value = json.loads(record.value)
    assert (record.topic, record.key, record.error) == (DLQ_TOPIC, None, "bad_topic")
    assert value["error"] == "bad_topic"
    assert value["topic"] == topic
    assert value["payload"] == '{"VP":{}}'


def test_bad_encoding_goes_to_dlq_as_base64():
    raw = b'{"VP":{"desi":"\xff\xfe"}}'  # not valid UTF-8
    record = build_record(GOOD_TOPIC, raw, T0)
    value = json.loads(record.value)
    assert (record.topic, record.key, record.error) == (DLQ_TOPIC, None, "bad_encoding")
    assert base64.b64decode(value["payload"]) == raw  # original bytes recoverable
