from datetime import datetime

from airflow.sdk import dag, task

DBT = "/opt/dbt-venv/bin/dbt"


@dag(
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["smoke"],
)
def smoke():
    @task
    def pipeline_code_importable() -> str:
        import common.db
        import gtfs.download
        import gtfs.load

        modules = (common.db, gtfs.download, gtfs.load)
        return ", ".join(m.__file__ for m in modules)

    @task
    def lake_writable() -> str:
        import os

        from gtfs.download import LAKE_DIR

        probe = LAKE_DIR / ".airflow_write_test"
        probe.write_text("ok")
        try:
            owner = probe.stat().st_uid
        finally:
            probe.unlink()  # always clean up, even if stat() fails
        if owner == 0:
            raise RuntimeError(
                f"files in {LAKE_DIR} would belong to root: set AIRFLOW_UID"
            )
        return f"wrote and removed {probe} as uid {os.getuid()}"

    @task
    def warehouse_reachable() -> str:
        import psycopg2

        from common.db import pg_conn_params

        conn = psycopg2.connect(**pg_conn_params("airflow-smoke"))
        try:
            with conn.cursor() as cur:
                cur.execute("select current_user, to_regclass('raw_gtfs.trips')")
                user, trips = cur.fetchone()
                if trips is None:
                    return f"connected as {user}; raw_gtfs.trips not loaded yet"
                cur.execute("select count(*) from raw_gtfs.trips")
                return (
                    f"connected as {user}; raw_gtfs.trips has {cur.fetchone()[0]} rows"
                )
        finally:
            conn.close()

    @task
    def dbt_runs() -> str:
        import re
        import subprocess

        out = subprocess.run(
            [DBT, "--version"], check=True, capture_output=True, text=True
        ).stdout
        core = re.search(r"installed:\s*(\S+)", out)
        postgres = re.search(r"postgres:\s*(\S+)", out)
        if not (core and postgres):
            raise RuntimeError(f"unexpected `dbt --version` output:\n{out}")
        return f"dbt-core {core[1]}, dbt-postgres {postgres[1]}"

    pipeline_code_importable() >> [lake_writable(), warehouse_reachable(), dbt_runs()]


smoke()
