"""Load one archived GTFS feed from bronze into raw_gtfs, in a single transaction.

Each loaded file becomes raw_gtfs.<name>: every column text, exactly as in the feed
(cleaning is dbt's job), plus _feed_date (the dt= folder of the zip) and _loaded_at.
Tables are created on first use, gain a column when the feed adds one, and are
emptied with TRUNCATE (never DROP: dbt views depend on them) before COPY.

stop_times.txt (~1.1 GB) is not loaded. It is read once to build raw_gtfs.trip_start:
first and last stop of every trip and its number of stops, enough to map HFP
journeys to trips. That is computed before the transaction starts, so the tables are
locked for seconds, not minutes.

Everything is one transaction: a failure or Ctrl+C leaves the previous load intact.

Usage:
    set -a; source .env; set +a
    python -m gtfs.load                     # latest feed in lake/bronze/gtfs
    python -m gtfs.load --date 2026-12-16   # a given day

Env: see common/db.py, plus LAKE_DIR (default <repo>/lake)
"""

import argparse
import csv
import io
import logging
import sys
import time
import zipfile
from datetime import date
from pathlib import Path

import psycopg2
from psycopg2 import sql

from common.db import pg_conn_params
from gtfs.download import LAKE_DIR, feed_path

SCHEMA = "raw_gtfs"
TABLES = ("agency", "routes", "trips", "stops", "calendar", "calendar_dates")
OPTIONAL_TABLES = ("feed_info",)
TRIP_START_COLUMNS = [
    "trip_id",
    "first_stop_id",
    "first_departure",
    "last_stop_id",
    "last_arrival",
    "n_stops",
]
COPY_CHUNK = 1024 * 1024

log = logging.getLogger("gtfs.load")


def open_member(zf: zipfile.ZipFile, name: str) -> io.TextIOWrapper:
    return io.TextIOWrapper(zf.open(name), encoding="utf-8-sig", newline="")


def read_header(f: io.TextIOBase) -> list[str]:
    columns = [c.strip() for c in next(csv.reader([f.readline()]), [])]
    if not columns or not all(columns):
        raise ValueError(f"empty or blank column name in header: {columns}")
    if len(set(columns)) != len(columns):
        raise ValueError(f"duplicate column in header: {columns}")
    if any(c.startswith("_") for c in columns):
        raise ValueError(f"header uses a reserved _ name: {columns}")
    return columns


def ensure_table(cur, schema: str, table: str, columns: list[str]) -> None:
    """Create the table if needed and add any column it does not have yet."""
    name = sql.Identifier(schema, table)
    cur.execute(
        sql.SQL(
            "CREATE TABLE IF NOT EXISTS {} ("
            "_feed_date date NOT NULL, _loaded_at timestamptz NOT NULL DEFAULT now())"
        ).format(name)
    )
    for column in columns:  # names come from a downloaded file: always Identifier
        cur.execute(
            sql.SQL("ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} text").format(
                name, sql.Identifier(column)
            )
        )


def replace_table(
    cur, schema: str, table: str, columns: list[str], f, feed_date: date
) -> int:
    """TRUNCATE the table and COPY the CSV rows of f (header already read) into it."""
    ensure_table(cur, schema, table, columns)
    name = sql.Identifier(schema, table)
    # COPY fills only the listed columns; the others take their default, so this is
    # how every row gets this feed's date without a second pass (UPDATE)
    cur.execute(
        sql.SQL("ALTER TABLE {} ALTER COLUMN _feed_date SET DEFAULT {}").format(
            name, sql.Literal(feed_date)
        )
    )
    cur.execute(sql.SQL("TRUNCATE {}").format(name))
    cur.copy_expert(
        sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT csv)").format(
            name, sql.SQL(", ").join(map(sql.Identifier, columns))
        ),
        f,
        size=COPY_CHUNK,
    )
    return cur.rowcount


def trip_starts(f: io.TextIOBase) -> list[tuple]:
    reader = csv.reader(f)
    header = [c.strip() for c in next(reader)]
    i_trip, i_arr, i_dep, i_stop, i_seq = (
        header.index(c)
        for c in (
            "trip_id",
            "arrival_time",
            "departure_time",
            "stop_id",
            "stop_sequence",
        )
    )
    # trip_id -> [first_seq, first_stop, first_dep, last_seq, last_stop, last_arr, n]
    trips: dict[str, list] = {}
    for row in reader:
        seq = int(row[i_seq])
        t = trips.get(row[i_trip])
        if t is None:
            trips[row[i_trip]] = [
                seq,
                row[i_stop],
                row[i_dep],
                seq,
                row[i_stop],
                row[i_arr],
                1,
            ]
            continue
        t[6] += 1
        if seq < t[0]:
            t[0:3] = seq, row[i_stop], row[i_dep]
        if seq > t[3]:
            t[3:6] = seq, row[i_stop], row[i_arr]
    return [(trip, t[1], t[2], t[4], t[5], t[6]) for trip, t in trips.items()]


def load_feed(conn, zip_path: Path, feed_date: date, schema: str = SCHEMA) -> dict:
    """Load the feed into schema in one transaction. Returns rows per table."""
    with zipfile.ZipFile(zip_path) as zf:
        names = set(zf.namelist())
        missing = [t for t in TABLES if f"{t}.txt" not in names]
        if missing:
            raise ValueError(f"{zip_path}: missing {', '.join(missing)}")
        tables = list(TABLES) + [t for t in OPTIONAL_TABLES if f"{t}.txt" in names]

        # The slow part, before any lock is taken
        started = time.monotonic()
        with open_member(zf, "stop_times.txt") as f:
            starts = trip_starts(f)
        log.info(
            "stop_times.txt -> %d trips in %.0f s",
            len(starts),
            time.monotonic() - started,
        )
        buf = io.StringIO()
        csv.writer(buf).writerows(starts)
        buf.seek(0)

        counts = {}
        with conn, conn.cursor() as cur:  # commit at the end, rollback on any error
            for table in tables:
                with open_member(zf, f"{table}.txt") as f:
                    columns = read_header(f)
                    counts[table] = replace_table(
                        cur, schema, table, columns, f, feed_date
                    )
            counts["trip_start"] = replace_table(
                cur, schema, "trip_start", TRIP_START_COLUMNS, buf, feed_date
            )
    return counts


def loaded_feed_date(conn, schema: str = SCHEMA) -> date | None:
    """Feed date currently in the schema, or None if nothing was ever loaded.

    Read from trip_start: it is written last, in the same transaction as every other
    table, so its date is the date of the whole load.
    """
    table = sql.Identifier(schema, "trip_start")
    with conn, conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s)", (f"{schema}.trip_start",))
        if cur.fetchone()[0] is None:
            return None
        cur.execute(sql.SQL("SELECT max(_feed_date) FROM {}").format(table))
        return cur.fetchone()[0]


def latest_feed_date(lake_dir: Path) -> date:
    days = sorted(
        p.parent.name.removeprefix("dt=")
        for p in (lake_dir / "bronze" / "gtfs").glob("dt=*/hsl.zip")
    )
    if not days:
        raise FileNotFoundError(
            f"no feed in {lake_dir / 'bronze' / 'gtfs'}: run gtfs.download"
        )
    return date.fromisoformat(days[-1])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", type=date.fromisoformat, help="feed day, YYYY-MM-DD")
    args = parser.parse_args(argv)

    logging.Formatter.converter = time.gmtime  # log times in UTC, like the bridge
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)sZ %(levelname)-7s %(message)s"
    )

    try:
        params = pg_conn_params("gtfs-load")
        feed_date = args.date or latest_feed_date(LAKE_DIR)
        zip_path = feed_path(LAKE_DIR, feed_date)
        log.info("loading %s into %s", zip_path, SCHEMA)
        started = time.monotonic()
        conn = psycopg2.connect(**params)
        try:
            counts = load_feed(conn, zip_path, feed_date, SCHEMA)
        finally:
            conn.close()
    except (OSError, ValueError, RuntimeError, zipfile.BadZipFile, psycopg2.Error) as e:
        log.error("load failed, raw_gtfs unchanged: %s", e)
        return 1

    log.info("loaded feed %s in %.0f s", feed_date, time.monotonic() - started)
    for table, n in counts.items():
        log.info("  %s.%-16s %9d rows", SCHEMA, table, n)
    return 0


if __name__ == "__main__":
    sys.exit(main())
