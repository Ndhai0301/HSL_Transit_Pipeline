"""Shared pytest fixtures and helpers.

One local SparkSession for the whole test run (~10 s start-up), and a tiny real
GTFS feed (tests/fixtures/gtfs_mini, see its README) for the GTFS tests.
"""

import json
import zipfile
from datetime import UTC, datetime
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"
KAFKA_TIMESTAMP = datetime(2026, 11, 23, 13, 55, tzinfo=UTC)
KAFKA_COLUMNS = (
    "key binary, value string, partition int, offset long, timestamp timestamp"
)

GTFS_MINI = FIXTURES / "gtfs_mini"


def make_zip(path: Path, files: dict[str, str | bytes]) -> Path:
    """Write a zip holding files (name -> content); str content is UTF-8 encoded."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    return path


def mini_feed(path: Path, changes: dict[str, str | bytes | None] | None = None) -> Path:
    """Zip tests/fixtures/gtfs_mini to path, with files replaced (or None: removed)."""
    files: dict[str, str | bytes | None] = {
        f.name: f.read_bytes() for f in sorted(GTFS_MINI.glob("*.txt"))
    }
    files.update(changes or {})
    return make_zip(path, {n: c for n, c in files.items() if c is not None})


def fixture_lines(name: str) -> list[str]:
    return (FIXTURES / name).read_text(encoding="utf-8").splitlines()


def edit_payload(line: str, change) -> str:
    """Return the fixture line with change(body) applied to its payload body."""
    envelope = json.loads(line)
    payload = json.loads(envelope["payload"])
    (body,) = payload.values()
    change(body)
    envelope["payload"] = json.dumps(payload)
    return json.dumps(envelope)


@pytest.fixture(scope="session")
def spark():
    from spark.session import build_spark

    session = build_spark("tests")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def kafka_df(spark):
    """Build a DataFrame shaped like Spark's Kafka source from envelope strings."""

    def make(values: list[str]):
        rows = [(None, v, 0, i, KAFKA_TIMESTAMP) for i, v in enumerate(values)]
        return spark.createDataFrame(rows, KAFKA_COLUMNS)

    return make
