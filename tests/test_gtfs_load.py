"""Tests for gtfs/load.py with the real mini feed in tests/fixtures/gtfs_mini.

Unit tests need nothing. Integration tests (marker "integration") load into a
throw-away schema of the warehouse and are skipped when it cannot be reached:
    docker compose up -d warehouse; set -a; source .env; set +a; pytest
"""

import io
import uuid
import zipfile
from datetime import date

import psycopg2
import pytest
from conftest import GTFS_MINI, mini_feed

from common.db import pg_conn_params
from gtfs.load import (
    TABLES,
    latest_feed_date,
    load_feed,
    loaded_feed_date,
    open_member,
    read_header,
    trip_starts,
)

FEED_DATE = date(2026, 11, 24)
NIGHT_TRIP = "1002_20261120_IP_1_2401"
DAY_TRIP = "1001_20261120_Ke_1_0537"
EXPECTED_TRIP_START = {  # see tests/fixtures/gtfs_mini/README.md
    NIGHT_TRIP: (NIGHT_TRIP, "1090416", "24:01:00", "1173433", "24:24:00", 4),
    DAY_TRIP: (DAY_TRIP, "1050417", "05:37:00", "1050416", "05:38:00", 2),
}


def mini_trip_starts():
    return {
        row[0]: row
        for row in trip_starts(
            io.StringIO((GTFS_MINI / "stop_times.txt").read_text(encoding="utf-8-sig"))
        )
    }


# --- unit tests --------------------------------------------------------------


def test_open_member_drops_the_bom(tmp_path):
    assert (GTFS_MINI / "stop_times.txt").read_bytes().startswith(b"\xef\xbb\xbf")
    with (
        zipfile.ZipFile(mini_feed(tmp_path / "hsl.zip")) as zf,
        open_member(zf, "stop_times.txt") as f,
    ):
        assert read_header(f)[0] == "trip_id"


def test_read_header_strips_spaces_and_leaves_the_rows():
    f = io.StringIO("stop_id, stop_name \n1010107,Meritullinkatu\n")
    assert read_header(f) == ["stop_id", "stop_name"]
    assert f.read() == "1010107,Meritullinkatu\n"


@pytest.mark.parametrize(
    "header", ["", "stop_id,,stop_name", "stop_id,stop_id", "stop_id,_feed_date"]
)
def test_read_header_rejects_unusable_headers(header):
    with pytest.raises(ValueError):
        read_header(io.StringIO(header + "\n"))


def test_trip_starts_compares_stop_sequence_as_a_number():
    # As text, "2" > "18" and the night trip would end at its 2nd stop
    assert mini_trip_starts()[NIGHT_TRIP] == EXPECTED_TRIP_START[NIGHT_TRIP]


def test_trip_starts_keeps_times_after_midnight_as_text():
    _, _, first_departure, _, last_arrival, _ = mini_trip_starts()[NIGHT_TRIP]
    assert (first_departure, last_arrival) == ("24:01:00", "24:24:00")


def test_trip_starts_separates_interleaved_trips():
    assert mini_trip_starts() == EXPECTED_TRIP_START


def test_latest_feed_date_ignores_days_without_a_zip(tmp_path):
    for day in ("2026-12-01", "2026-12-16"):
        mini_feed(tmp_path / "bronze" / "gtfs" / f"dt={day}" / "hsl.zip")
    (tmp_path / "bronze" / "gtfs" / "dt=2026-12-20").mkdir()  # failed download
    assert latest_feed_date(tmp_path) == date(2026, 12, 16)


def test_latest_feed_date_without_any_feed(tmp_path):
    with pytest.raises(FileNotFoundError):
        latest_feed_date(tmp_path)


# --- integration tests: a real Postgres, a throw-away schema -----------------


@pytest.fixture
def pg():
    """(connection, schema): a new empty schema, dropped after the test."""
    try:
        conn = psycopg2.connect(**pg_conn_params("gtfs-tests"))
    except (RuntimeError, psycopg2.OperationalError) as e:
        pytest.skip(f"warehouse not reachable: {str(e).splitlines()[0]}")
    schema = f"test_gtfs_{uuid.uuid4().hex[:8]}"
    with conn, conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA {schema}")
    try:
        yield conn, schema
    finally:
        conn.rollback()
        with conn, conn.cursor() as cur:
            cur.execute(f"DROP SCHEMA {schema} CASCADE")
        conn.close()


def query(conn, sql_text: str) -> list[tuple]:
    with conn, conn.cursor() as cur:
        cur.execute(sql_text)
        return cur.fetchall()


def row_counts(conn, schema: str) -> dict[str, int]:
    tables = [*TABLES, "feed_info", "trip_start"]
    return {t: query(conn, f"SELECT count(*) FROM {schema}.{t}")[0][0] for t in tables}


@pytest.mark.integration
def test_load_feed_fills_every_table(pg, tmp_path):
    conn, schema = pg
    counts = load_feed(conn, mini_feed(tmp_path / "hsl.zip"), FEED_DATE, schema)

    assert counts == row_counts(conn, schema)
    assert counts["trips"] == counts["trip_start"] == 2
    assert counts["stops"] == 5


@pytest.mark.integration
def test_load_feed_twice_does_not_duplicate(pg, tmp_path):
    conn, schema = pg
    feed = mini_feed(tmp_path / "hsl.zip")
    load_feed(conn, feed, FEED_DATE, schema)
    first = row_counts(conn, schema)
    load_feed(conn, feed, FEED_DATE, schema)
    assert row_counts(conn, schema) == first


@pytest.mark.integration
def test_trip_start_in_the_database(pg, tmp_path):
    conn, schema = pg
    load_feed(conn, mini_feed(tmp_path / "hsl.zip"), FEED_DATE, schema)
    rows = query(
        conn,
        f"SELECT trip_id, first_stop_id, first_departure, last_stop_id, last_arrival,"
        f" n_stops FROM {schema}.trip_start",
    )
    # every column is text in raw_gtfs, n_stops included
    assert {r[0]: r for r in rows} == {
        k: (*v[:5], str(v[5])) for k, v in EXPECTED_TRIP_START.items()
    }


@pytest.mark.integration
def test_columns_are_text_without_bom_and_values_untouched(pg, tmp_path):
    conn, schema = pg
    load_feed(conn, mini_feed(tmp_path / "hsl.zip"), FEED_DATE, schema)

    columns = query(
        conn,
        "SELECT table_name, column_name, data_type FROM information_schema.columns"
        f" WHERE table_schema = '{schema}' AND column_name NOT LIKE '\\_%'",
    )
    assert {data_type for _, _, data_type in columns} == {"text"}
    assert not [c for _, c, _ in columns if "\ufeff" in c]
    # bronze is not cleaned: the one-space parent_station stays as it is
    assert query(
        conn, f"SELECT parent_station FROM {schema}.stops WHERE stop_id = '1010107'"
    ) == [(" ",)]


@pytest.mark.integration
def test_feed_date_and_one_loaded_at_for_all_tables(pg, tmp_path):
    conn, schema = pg
    load_feed(conn, mini_feed(tmp_path / "hsl.zip"), FEED_DATE, schema)
    union = " UNION ".join(
        f"SELECT _feed_date, _loaded_at FROM {schema}.{t}"
        for t in [*TABLES, "feed_info", "trip_start"]
    )
    rows = query(conn, union)
    assert len(rows) == 1  # one transaction: a single now() everywhere
    assert rows[0][0] == FEED_DATE


@pytest.mark.integration
def test_new_column_in_the_feed_is_added(pg, tmp_path):
    conn, schema = pg
    load_feed(conn, mini_feed(tmp_path / "a.zip"), FEED_DATE, schema)
    routes = (GTFS_MINI / "routes.txt").read_text(encoding="utf-8").splitlines()
    with_color = (
        "\n".join([routes[0] + ",route_color"] + [r + ",00985F" for r in routes[1:]])
        + "\n"
    )

    load_feed(
        conn,
        mini_feed(tmp_path / "b.zip", {"routes.txt": with_color}),
        date(2026, 11, 25),
        schema,
    )

    assert query(conn, f"SELECT DISTINCT route_color FROM {schema}.routes") == [
        ("00985F",)
    ]


@pytest.mark.integration
def test_failed_load_keeps_the_previous_feed(pg, tmp_path):
    conn, schema = pg
    load_feed(conn, mini_feed(tmp_path / "a.zip"), FEED_DATE, schema)
    before = row_counts(conn, schema)
    # stops.txt is loaded after agency, routes and trips: those must be rolled back
    broken = mini_feed(
        tmp_path / "b.zip", {"stops.txt": 'stop_id,stop_name\n"unterminated\n'}
    )

    with pytest.raises(psycopg2.Error):
        load_feed(conn, broken, date(2026, 11, 25), schema)

    assert row_counts(conn, schema) == before
    assert query(conn, f"SELECT DISTINCT _feed_date FROM {schema}.routes") == [
        (FEED_DATE,)
    ]


@pytest.mark.integration
def test_loaded_feed_date(pg, tmp_path):
    conn, schema = pg
    assert loaded_feed_date(conn, schema) is None  # nothing loaded yet

    load_feed(conn, mini_feed(tmp_path / "a.zip"), FEED_DATE, schema)
    assert loaded_feed_date(conn, schema) == FEED_DATE

    load_feed(conn, mini_feed(tmp_path / "b.zip"), date(2026, 11, 25), schema)
    assert loaded_feed_date(conn, schema) == date(2026, 11, 25)
