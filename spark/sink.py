import logging
import os
from collections.abc import Iterable, Iterator
from itertools import islice

import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame

PAGE_SIZE = 1000

log = logging.getLogger("stream.sink")


def pg_conn_params() -> dict:
    missing = [n for n in ("POSTGRES_DB", "PIPELINE_PASSWORD") if not os.environ.get(n)]
    if missing:
        raise RuntimeError(
            f"missing env {', '.join(missing)}: run `set -a; source .env; set +a` first"
        )
    return {
        "host": os.environ.get("WAREHOUSE_HOST", "localhost"),
        "port": int(os.environ.get("WAREHOUSE_PORT", "5432")),
        "dbname": os.environ["POSTGRES_DB"],
        "user": os.environ.get("WAREHOUSE_USER", "pipeline"),
        "password": os.environ["PIPELINE_PASSWORD"],
        "application_name": "hfp-stream",
        "connect_timeout": 10,
        # Spark hands timestamps to Python as naive UTC datetimes; Postgres reads a
        # naive value in the session time zone, so the session must be UTC
        "options": "-c timezone=UTC",
    }


def insert_statement(table: str, columns: list[str]) -> sql.Composed:
    schema, name = table.split(".")
    return sql.SQL("INSERT INTO {} ({}) VALUES %s ON CONFLICT DO NOTHING").format(
        sql.Identifier(schema, name),
        sql.SQL(", ").join(sql.Identifier(c) for c in columns),
    )


def _pages(rows: Iterable, size: int) -> Iterator[list]:
    it = iter(rows)
    while page := list(islice(it, size)):
        yield page


def insert_rows(cur, table: str, columns: list[str], rows: Iterable) -> int:
    stmt = insert_statement(table, columns)
    inserted = 0
    for page in _pages(rows, PAGE_SIZE):
        execute_values(cur, stmt, page, page_size=len(page))
        inserted += cur.rowcount
    return inserted


def write_partition(
    rows: Iterable, table: str, columns: list[str], params: dict
) -> int:
    rows = iter(rows)
    first = next(rows, None)
    if first is None:
        return 0
    conn = psycopg2.connect(**params)
    try:
        with conn, conn.cursor() as cur:  # "with conn": commit, or roll back on error
            return insert_rows(cur, table, columns, [first, *rows])
    finally:
        conn.close()


class PostgresSink:
    def __init__(self, table: str, columns: list[str]) -> None:
        self.table = table
        self.columns = list(columns)
        self.params = pg_conn_params()
        self.batches = 0
        self.rows_in = 0
        self.inserted = 0

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        table, columns, params = self.table, self.columns, self.params
        new_rows = batch_df.sparkSession.sparkContext.accumulator(0)

        def write(rows):
            new_rows.add(write_partition(rows, table, columns, params))

        batch_df = batch_df.persist()
        try:
            n = batch_df.count()
            if n:
                batch_df.foreachPartition(write)
        finally:
            batch_df.unpersist()

        self.batches += 1
        self.rows_in += n
        self.inserted += new_rows.value
        log.debug("%s batch %d: %d rows, %d new", table, batch_id, n, new_rows.value)
