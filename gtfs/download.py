"""Download the HSL GTFS feed into bronze: lake/bronze/gtfs/dt=<UTC date>/hsl.zip.

HSL publishes only the current feed and old ones cannot be fetched again, so one
copy is archived per day, untouched. The date is the actual download date (UTC),
never an Airflow logical date: a feed downloaded today is today's feed.

The file appears atomically: download into hsl.zip.part in the same folder, check
it, then rename. A failed download leaves nothing behind, so "hsl.zip exists"
always means "a complete, checked feed".

Usage:
    python -m gtfs.download            # skip if today's feed is already there
    python -m gtfs.download --force    # download again and replace it

Env:
    LAKE_DIR   default <repo>/lake
    GTFS_URL   default the HSL feed
"""

import argparse
import logging
import os
import shutil
import sys
import time
import urllib.request
import zipfile
import zlib
from datetime import UTC, date, datetime
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
LAKE_DIR = Path(os.environ.get("LAKE_DIR", REPO / "lake"))
GTFS_URL = os.environ.get(
    "GTFS_URL", "https://infopalvelut.storage.hsldev.com/gtfs/hsl.zip"
)

REQUIRED_FILES = {
    "agency.txt",
    "routes.txt",
    "trips.txt",
    "stops.txt",
    "stop_times.txt",
    "calendar.txt",
    "calendar_dates.txt",
}

TIMEOUT_S = 60
CHUNK = 1024 * 1024

log = logging.getLogger("gtfs.download")


class BadFeed(Exception):
    """The downloaded file is not a usable GTFS feed."""


def feed_path(lake_dir: Path, day: date) -> Path:
    return lake_dir / "bronze" / "gtfs" / f"dt={day.isoformat()}" / "hsl.zip"


def check_feed(path: Path) -> dict[str, int]:
    try:
        with zipfile.ZipFile(path) as zf:
            broken = zf.testzip()
            sizes = {i.filename: i.file_size for i in zf.infolist()}
    except zipfile.BadZipFile as e:
        raise BadFeed(f"{path.name} is not a zip file: {e}") from e
    except (zlib.error, EOFError) as e:  # a member's compressed data is damaged
        raise BadFeed(f"{path.name} is corrupt: {e}") from e
    if broken is not None:
        raise BadFeed(f"{path.name}: {broken} is corrupt")
    missing = REQUIRED_FILES - sizes.keys()
    if missing:
        raise BadFeed(f"{path.name}: missing {', '.join(sorted(missing))}")
    return sizes


def download_feed(url: str, dest: Path) -> dict[str, int]:
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_name(dest.name + ".part")
    try:
        with (
            urllib.request.urlopen(url, timeout=TIMEOUT_S) as resp,
            open(part, "wb") as f,
        ):
            shutil.copyfileobj(resp, f, CHUNK)
        sizes = check_feed(part)
        os.replace(part, dest)
    except BaseException:
        part.unlink(missing_ok=True)
        raise
    return sizes


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--force", action="store_true", help="replace today's feed")
    args = parser.parse_args(argv)

    logging.Formatter.converter = time.gmtime  # log times in UTC, like the bridge
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)sZ %(levelname)-7s %(message)s"
    )

    dest = feed_path(LAKE_DIR, datetime.now(UTC).date())
    if dest.exists() and not args.force:
        log.info("%s already exists, skipping (use --force to replace)", dest)
        return 0

    log.info("downloading %s", GTFS_URL)
    started = time.monotonic()
    try:
        sizes = download_feed(GTFS_URL, dest)
    except (OSError, BadFeed) as e:  # URLError and HTTPError are OSErrors
        log.error("download failed, nothing saved: %s", e)
        return 1

    log.info(
        "saved %s (%.1f MB in %.0f s)",
        dest,
        dest.stat().st_size / 1e6,
        time.monotonic() - started,
    )
    for name in sorted(sizes):
        log.info("  %-20s %12d bytes", name, sizes[name])
    return 0


if __name__ == "__main__":
    sys.exit(main())
