"""Tests for spark/transform.py with real fixture lines (tests/fixtures/README.md).

Line numbers in comments are 1-based, as in the fixture README.
"""

import json
import re
from datetime import date, datetime
from pathlib import Path

import pytest
from conftest import edit_payload, fixture_lines

from spark import transform as T

VP = fixture_lines("hfp_vp_sample.txt")
ARRDEP = fixture_lines("hfp_arrdep_sample.txt")
SCHEMA_SQL = Path(__file__).parents[1] / "warehouse" / "init" / "02_schema.sql"


def parsed(kafka_df, lines):
    return T.parse_payload(T.parse_envelope(kafka_df(lines)))


def errors(kafka_df, lines):
    return [r.error for r in parsed(kafka_df, lines).orderBy("offset").collect()]


def table_columns(table: str) -> list[str]:
    """Column names of a silver table, in order, read from the DDL."""
    sql = SCHEMA_SQL.read_text(encoding="utf-8")
    block = re.search(
        rf"CREATE TABLE silver\.{table}\s*\((.*?)\n\);", sql, re.DOTALL
    ).group(1)
    names = []
    for line in block.splitlines():
        line = line.split("--")[0].strip()
        if line and not line.upper().startswith(("PRIMARY", "CHECK", "CONSTRAINT")):
            names.append(line.split()[0])
    return names


# --- envelope and payload --------------------------------------------------


def test_valid_lines_have_no_error(kafka_df):
    assert errors(kafka_df, VP[:16] + ARRDEP) == [None] * 24


def test_truncated_payload_is_bad_payload(kafka_df):
    assert errors(kafka_df, [VP[16]]) == ["bad_payload"]  # line 17


@pytest.mark.parametrize(
    "value",
    ["not json", "{}", '{"topic": "/hfp/v2/x", "received_at": "2026-11-23T13:55:00Z"}'],
)
def test_broken_envelope(kafka_df, value):
    assert errors(kafka_df, [value]) == ["bad_envelope"]


@pytest.mark.parametrize(
    "payload",
    ['{"DUE": {"oper": 40}}', '{"VP": {}, "ARR": {}}', "[1, 2]", '"text"'],
)
def test_unexpected_payload_shape(kafka_df, payload):
    envelope = json.loads(VP[0])
    envelope["payload"] = payload
    assert errors(kafka_df, [json.dumps(envelope)]) == ["bad_payload"]


@pytest.mark.parametrize(
    ("line", "change"),
    [
        (VP[0], lambda b: b.pop("tst")),
        (VP[0], lambda b: b.update(oper="abc")),
        (ARRDEP[0], lambda b: b.pop("stop")),  # stop_id is NOT NULL in silver
    ],
    ids=["no_tst", "oper_not_a_number", "arr_without_stop"],
)
def test_missing_fields(kafka_df, line, change):
    assert errors(kafka_df, [edit_payload(line, change)]) == ["missing_fields"]


# --- silver: vehicle_position ----------------------------------------------


def test_vehicle_position_columns_match_the_table(kafka_df):
    assert T.VP_COLUMNS == table_columns("vehicle_position")
    assert T.to_vehicle_position(parsed(kafka_df, VP[:1])).columns == T.VP_COLUMNS


def test_vehicle_position_values(kafka_df):
    (row,) = T.to_vehicle_position(parsed(kafka_df, VP[:1])).collect()
    assert (row.oper, row.veh, row.route) == (40, 445, "1006")
    assert row.next_stop == json.loads(VP[0])["topic"].split("/")[13]
    assert isinstance(row.tst, datetime) and row.dir in (1, 2)


def test_lost_gps_keeps_the_row_with_null_coordinates(kafka_df):
    rows = T.to_vehicle_position(parsed(kafka_df, VP[8:12])).collect()  # lines 9-12
    assert len(rows) == 4
    assert all(r.lat is None and r.lon is None and r.loc == "GPS" for r in rows)


def test_non_revenue_route_is_kept_as_text(kafka_df):
    (row,) = T.to_vehicle_position(parsed(kafka_df, [VP[13]])).collect()  # line 14
    assert row.route == "1009TX"


def test_out_of_range_dir_and_start_become_null_not_dlq(kafka_df):
    line = edit_payload(VP[0], lambda b: b.update(dir="3", start="5:28"))
    rows = T.to_vehicle_position(parsed(kafka_df, [line])).collect()
    assert len(rows) == 1 and rows[0].dir is None and rows[0].start_time is None


# --- silver: stop_event ----------------------------------------------------


def test_stop_event_columns_match_the_table(kafka_df):
    assert T.STOP_EVENT_COLUMNS == table_columns("stop_event")
    assert T.to_stop_event(parsed(kafka_df, ARRDEP[:1])).columns == T.STOP_EVENT_COLUMNS


def test_arr_values_types_and_utc(kafka_df):
    (row,) = T.to_stop_event(parsed(kafka_df, ARRDEP[:1])).collect()  # line 1
    assert (row.event_type, row.oper, row.veh, row.route) == ("ARR", 40, 632, "1011")
    assert row.tst == datetime(2026, 11, 23, 13, 53, 0, 382000)  # UTC, naive in Python
    assert row.ttarr == datetime(2026, 11, 23, 13, 52)
    assert row.received_at == datetime(2026, 11, 23, 13, 53, 1, 62000)
    assert row.oday == date(2026, 11, 23)  # Helsinki operating day, unchanged
    assert (row.start_time, row.dir, row.stop_id) == ("15:41", 2, "1210404")


def test_dep_stop_comes_from_payload_not_topic(kafka_df):
    (row,) = T.to_stop_event(parsed(kafka_df, [ARRDEP[1]])).collect()  # line 2, DEP
    topic_next_stop = json.loads(ARRDEP[1])["topic"].split("/")[13]
    assert row.event_type == "DEP"
    assert row.stop_id != topic_next_stop


def test_vp_and_stop_events_are_split(kafka_df):
    p = parsed(kafka_df, VP[:16] + ARRDEP)
    assert T.to_vehicle_position(p).count() == 16
    assert T.to_stop_event(p).count() == 8


# --- DLQ ---------------------------------------------------------------------


def test_dlq_keeps_the_original_record_and_reason(kafka_df):
    dlq = (
        T.to_dlq(parsed(kafka_df, [VP[0], VP[16], "not json"]))
        .orderBy("value")
        .collect()
    )
    assert len(dlq) == 2
    by_error = {json.loads(r.value)["error"]: json.loads(r.value) for r in dlq}
    assert by_error["bad_payload"]["value"] == VP[16]
    assert by_error["bad_payload"]["source"] == {"partition": 0, "offset": 1}
    assert by_error["bad_envelope"]["value"] == "not json"


# --- bronze ------------------------------------------------------------------


def test_bronze_keeps_every_record(kafka_df):
    lines = [VP[0], ARRDEP[0], ARRDEP[1], VP[16], "not json"]
    rows = (
        T.to_bronze(T.parse_envelope(kafka_df(lines))).orderBy("kafka_offset").collect()
    )
    assert [r.event_type for r in rows] == ["VP", "ARR", "DEP", "VP", "unknown"]
    assert [r.value for r in rows] == lines
    assert rows[0].ingest_date == date(2026, 11, 23)


# --- dedup -------------------------------------------------------------------


def test_dedup_batch_keeps_one_of_four_copies(kafka_df):
    vp = T.to_vehicle_position(parsed(kafka_df, VP[:8]))  # 4 copies + 4 distinct
    assert T.dedup_vp(vp).count() == 5


def test_dedup_in_a_real_stream(spark, tmp_path):
    source = tmp_path / "in"
    source.mkdir()
    (source / "part-0.txt").write_text("\n".join(VP[:8]) + "\n", encoding="utf-8")

    stream = T.dedup_vp(T.to_vehicle_position(T.parse_payload(T.parse_envelope(
        spark.readStream.text(str(source))
    ))))  # fmt: skip
    query = (
        stream.writeStream.format("memory")
        .queryName("vp_dedup_test")
        .option("checkpointLocation", str(tmp_path / "checkpoint"))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination(120)
    assert spark.table("vp_dedup_test").count() == 5
