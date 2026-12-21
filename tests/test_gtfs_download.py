"""Tests for gtfs/download.py. No network: urllib reads file:// URLs too."""

import shutil
from datetime import UTC, date, datetime

import pytest
from conftest import make_zip, mini_feed

from gtfs import download
from gtfs.download import BadFeed, check_feed, download_feed, feed_path


class Interrupted(BaseException):
    """Stands for Ctrl+C. Not KeyboardInterrupt itself: pytest would stop the run."""


def leftovers(folder):
    return sorted(p.name for p in folder.iterdir()) if folder.exists() else []


def test_feed_path_is_partitioned_by_day(tmp_path):
    assert feed_path(tmp_path, date(2026, 12, 16)) == (
        tmp_path / "bronze" / "gtfs" / "dt=2026-12-16" / "hsl.zip"
    )


def test_check_feed_accepts_a_complete_feed(tmp_path):
    sizes = check_feed(mini_feed(tmp_path / "hsl.zip"))
    assert download.REQUIRED_FILES <= sizes.keys()
    assert sizes["stop_times.txt"] > 0


def test_check_feed_names_the_missing_file(tmp_path):
    feed = mini_feed(tmp_path / "hsl.zip", {"stop_times.txt": None})
    with pytest.raises(BadFeed, match="missing stop_times.txt"):
        check_feed(feed)


def test_check_feed_rejects_a_file_that_is_not_a_zip(tmp_path):
    page = tmp_path / "hsl.zip"
    page.write_text("<html>maintenance</html>")
    with pytest.raises(BadFeed, match="not a zip"):
        check_feed(page)


def test_check_feed_rejects_a_corrupt_member(tmp_path):
    feed = make_zip(tmp_path / "hsl.zip", {"agency.txt": "x" * 1000})
    data = bytearray(feed.read_bytes())
    data[40] ^= 0xFF  # inside the compressed bytes of agency.txt
    feed.write_bytes(bytes(data))
    with pytest.raises(BadFeed):
        check_feed(feed)


def test_download_saves_the_feed_and_no_part_file(tmp_path):
    source = mini_feed(tmp_path / "source" / "hsl.zip")
    dest = feed_path(tmp_path / "lake", date(2026, 12, 16))

    sizes = download_feed(source.as_uri(), dest)

    assert dest.read_bytes() == source.read_bytes()
    assert leftovers(dest.parent) == ["hsl.zip"]
    assert "trips.txt" in sizes


def test_download_from_a_missing_url_leaves_nothing(tmp_path):
    dest = feed_path(tmp_path / "lake", date(2026, 12, 16))
    with pytest.raises(OSError):
        download_feed((tmp_path / "nope.zip").as_uri(), dest)
    assert leftovers(dest.parent) == []


def test_download_of_a_bad_file_leaves_nothing(tmp_path):
    page = tmp_path / "page.html"
    page.write_text("<html>maintenance</html>")
    dest = feed_path(tmp_path / "lake", date(2026, 12, 16))
    with pytest.raises(BadFeed):
        download_feed(page.as_uri(), dest)
    assert leftovers(dest.parent) == []


def test_interrupted_download_keeps_the_previous_feed(tmp_path, monkeypatch):
    dest = feed_path(tmp_path / "lake", date(2026, 12, 16))
    old = mini_feed(dest)
    before = old.read_bytes()

    def copy_then_interrupt(src, dst, length=0):
        dst.write(src.read(100))  # a half-written .part exists now
        raise Interrupted

    monkeypatch.setattr(shutil, "copyfileobj", copy_then_interrupt)
    source = mini_feed(tmp_path / "source" / "hsl.zip")
    with pytest.raises(Interrupted):
        download_feed(source.as_uri(), dest)

    assert dest.read_bytes() == before
    assert leftovers(dest.parent) == ["hsl.zip"]


@pytest.fixture
def lake(tmp_path, monkeypatch):
    """main() reads LAKE_DIR and GTFS_URL at import time: patch the module."""
    lake_dir = tmp_path / "lake"
    monkeypatch.setattr(download, "LAKE_DIR", lake_dir)
    monkeypatch.setattr(
        download, "GTFS_URL", mini_feed(tmp_path / "source" / "hsl.zip").as_uri()
    )
    return lake_dir


def today_feed(lake_dir):
    return feed_path(lake_dir, datetime.now(UTC).date())


def test_main_downloads_todays_feed(lake):
    assert download.main([]) == 0
    assert today_feed(lake).exists()


def test_main_skips_when_today_is_already_there(lake):
    existing = mini_feed(today_feed(lake), {"feed_info.txt": None})
    before = existing.read_bytes()
    assert download.main([]) == 0
    assert existing.read_bytes() == before


def test_main_force_replaces_todays_feed(lake):
    existing = mini_feed(today_feed(lake), {"feed_info.txt": None})
    before = existing.read_bytes()
    assert download.main(["--force"]) == 0
    assert existing.read_bytes() != before


def test_main_returns_1_on_failure(lake, tmp_path, monkeypatch):
    monkeypatch.setattr(download, "GTFS_URL", (tmp_path / "nope.zip").as_uri())
    assert download.main([]) == 1
    assert not today_feed(lake).exists()
