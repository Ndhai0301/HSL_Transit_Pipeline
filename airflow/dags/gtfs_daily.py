"""Daily GTFS batch: archive today's HSL feed in bronze, load raw_gtfs, rebuild staging.

    download  ->  load  ->  dbt_build_gtfs

- Runs every hour, does the real work once a day: the PC is not always on at a fixed
  hour, and a day that is not downloaded is lost (2026-12-25: off at 04:30). Later
  runs find the zip already archived (download is quick) and today's feed already
  loaded (load is skipped, so what follows it is skipped too).

- The feed date is the day it was downloaded (UTC), never the run's logical date:
  HSL serves only the current feed, so a past day cannot be fetched again.
  For the same reason catchup is off: a missed day is lost, not "caught up".
- Both tasks are safe to re-run on the same day: download skips a feed that is
  already archived, load replaces the tables in one transaction (no duplicates).
  The skip decision is in load, not download: if load failed an hour ago, the zip
  is there but the tables are not, and load must still run.
- Tasks call the library functions, not main(): Airflow marks a task failed only
  when it raises, and main() returns an exit code instead.
- dbt_build_gtfs rebuilds the GTFS staging views and seed and runs their tests
  (dbt build --select tag:gtfs). A failed test fails the task: the new feed breaks
  an assumption (duplicate key, unknown route_type...) and must be looked at.
  --indirect-selection cautious leaves out tests that also read HFP models
  (assert_stop_event_stop_in_gtfs): they depend on Spark, not on this feed.
"""

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task

DBT = "/opt/dbt-venv/bin/dbt"  # own venv in the image: dbt's deps clash with Airflow's
DBT_PROJECT_DIR = "/opt/pipeline/dbt"  # ./dbt mounted (docker-compose.yaml)


@dag(
    schedule="15 * * * *",  # every hour at :15, real work once a day (see above)
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,  # two loads at once would wait on each other's TRUNCATE locks
    tags=["gtfs"],
    doc_md=__doc__,
)
def gtfs_daily():
    @task(
        retries=3,
        retry_delay=timedelta(minutes=10),
        execution_timeout=timedelta(minutes=30),  # ~4 min normally
    )
    def download() -> str:
        """Archive today's feed in lake/bronze/gtfs; return its day as YYYY-MM-DD."""
        import logging

        from gtfs.download import GTFS_URL, LAKE_DIR, download_feed, feed_path

        log = logging.getLogger(__name__)
        day = datetime.now(UTC).date()
        dest = feed_path(LAKE_DIR, day)
        if dest.exists():
            log.info("%s already there, not downloading again", dest)
        else:
            sizes = download_feed(GTFS_URL, dest)  # raises on any failure
            log.info(
                "saved %s: %d files, %.1f MB",
                dest,
                len(sizes),
                dest.stat().st_size / 1e6,
            )
        return day.isoformat()

    @task(
        retries=1,
        retry_delay=timedelta(minutes=5),
        execution_timeout=timedelta(minutes=15),  # ~30 s normally
    )
    def load(feed_day: str) -> dict[str, int]:
        """Load the feed archived by download (not "the latest") into raw_gtfs."""
        import logging
        from datetime import date

        import psycopg2
        from airflow.sdk.exceptions import AirflowSkipException

        from common.db import pg_conn_params
        from gtfs.download import LAKE_DIR, feed_path
        from gtfs.load import load_feed, loaded_feed_date

        log = logging.getLogger(__name__)
        day = date.fromisoformat(feed_day)
        conn = psycopg2.connect(**pg_conn_params("airflow-gtfs-load"))
        try:
            if loaded_feed_date(conn) == day:
                # Skipped (not success): the tasks after load are skipped as well
                raise AirflowSkipException(f"raw_gtfs already has the feed of {day}")
            counts = load_feed(conn, feed_path(LAKE_DIR, day), day)
        finally:
            conn.close()
        for table, n in counts.items():
            log.info("raw_gtfs.%s: %d rows", table, n)
        return counts

    @task.bash(
        cwd=DBT_PROJECT_DIR,
        retries=1,  # a lost connection; a failed test fails again, no point retrying more
        retry_delay=timedelta(minutes=5),
        execution_timeout=timedelta(minutes=10),  # ~15 s normally
    )
    def dbt_build_gtfs() -> str:
        """Rebuild and test the GTFS staging models with the feed just loaded."""
        # No env=: the task keeps the container's env (POSTGRES_*, DBT_PROFILES_DIR,
        # DBT_TARGET_PATH...), which profiles.yml and dbt read.
        return f"{DBT} build --select tag:gtfs --indirect-selection cautious"

    # load skipped (feed already loaded) -> dbt_build_gtfs skipped too
    load(download()) >> dbt_build_gtfs()


gtfs_daily()
