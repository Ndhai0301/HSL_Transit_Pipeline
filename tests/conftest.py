"""Shared pytest fixtures. One local SparkSession for the whole test run (~10 s start-up)."""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"
KAFKA_TIMESTAMP = datetime(2026, 11, 23, 13, 55, tzinfo=UTC)
KAFKA_COLUMNS = (
    "key binary, value string, partition int, offset long, timestamp timestamp"
)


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
