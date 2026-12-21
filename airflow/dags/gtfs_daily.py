"""Daily GTFS batch (step 5.5): archive today's HSL feed in bronze, then load raw_gtfs.

    download  ->  load  ->  (Phase 6: dbt build --select tag:gtfs)

- The feed date is the day it was downloaded (UTC), never the run's logical date:
  HSL serves only the current feed, so a past day cannot be fetched again.
  For the same reason catchup is off: a missed day is lost, not "caught up".
- Both tasks are safe to re-run on the same day: download skips a feed that is
  already archived, load replaces the tables in one transaction (no duplicates).
- Tasks call the library functions, not main(): Airflow marks a task failed only
  when it raises, and main() returns an exit code instead.
"""

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task


@dag(
    schedule="30 4 * * *",  # 04:30 UTC = 06:30 Helsinki (winter)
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

        from common.db import pg_conn_params
        from gtfs.download import LAKE_DIR, feed_path
        from gtfs.load import load_feed

        log = logging.getLogger(__name__)
        day = date.fromisoformat(feed_day)
        conn = psycopg2.connect(**pg_conn_params("airflow-gtfs-load"))
        try:
            counts = load_feed(conn, feed_path(LAKE_DIR, day), day)
        finally:
            conn.close()
        for table, n in counts.items():
            log.info("raw_gtfs.%s: %d rows", table, n)
        return counts

    load(download())
    # Phase 6: >> dbt build --select tag:gtfs --indirect-selection cautious


gtfs_daily()
