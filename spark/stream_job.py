import logging
import os
import signal
import sys
import threading
import time
from collections import Counter
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from bridge.record import DLQ_TOPIC, RAW_TOPIC
from spark import transform as T
from spark.session import KAFKA_BOOTSTRAP, build_spark
from spark.sink import PostgresSink

REPO = Path(__file__).resolve().parents[1]
LAKE_DIR = Path(os.environ.get("LAKE_DIR", REPO / "lake"))
CHECKPOINT_DIR = Path(os.environ.get("CHECKPOINT_DIR", REPO / "checkpoints"))
STATS_INTERVAL_S = 30

log = logging.getLogger("stream")


def read_kafka(spark: SparkSession, max_offsets: int) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", RAW_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", max_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )


def read_parsed(spark: SparkSession, max_offsets: int) -> DataFrame:
    return T.parse_payload(T.parse_envelope(read_kafka(spark, max_offsets)))


def start_query(df: DataFrame, name: str, trigger: str, configure) -> StreamingQuery:
    writer = (
        df.writeStream.queryName(name)
        .outputMode("append")
        .option("checkpointLocation", str(CHECKPOINT_DIR / name))
        .trigger(processingTime=trigger)
    )
    return configure(writer).start()


def start_queries(
    spark: SparkSession, sinks: dict[str, PostgresSink]
) -> list[StreamingQuery]:
    bronze = T.to_bronze(T.parse_envelope(read_kafka(spark, 500_000))).coalesce(1)
    vp = T.dedup_vp(T.to_vehicle_position(read_parsed(spark, 50_000)))
    stops = T.to_stop_event(read_parsed(spark, 100_000))
    dlq = T.to_dlq(read_parsed(spark, 200_000))

    return [
        start_query(
            bronze,
            "bronze",
            "5 minutes",
            lambda w: (
                w.format("parquet")
                .partitionBy("ingest_date", "event_type")
                .option("path", str(LAKE_DIR / "bronze" / "hfp"))
            ),
        ),
        start_query(
            vp,
            "vehicle_position",
            "10 seconds",
            lambda w: w.foreachBatch(sinks["vehicle_position"]),
        ),
        start_query(
            stops,
            "stop_event",
            "30 seconds",
            lambda w: w.foreachBatch(sinks["stop_event"]),
        ),
        start_query(
            dlq,
            "dlq",
            "1 minute",
            lambda w: (
                w.format("kafka")
                .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                .option("topic", DLQ_TOPIC)
            ),
        ),
    ]


class Monitor:
    def __init__(self, queries: list[StreamingQuery], sinks: dict[str, PostgresSink]):
        self.queries = queries
        self.sinks = sinks
        self.last_seen: dict[str, str] = {}
        self.sink_seen: Counter = Counter()
        self.failed: set[str] = set()

    def report(self) -> None:
        for q in self.queries:
            if q.isActive:
                self._report_progress(q)
            elif q.name not in self.failed:
                self.failed.add(q.name)
                log.error("%s DIED, other queries go on: %s", q.name, q.exception())

    def _report_progress(self, q: StreamingQuery) -> None:
        # recentProgress, not lastProgress: several batches may have run since then.
        # Compare timestamps, not batchId: idle triggers reuse the id of the next batch.
        # Only real batches have an "addBatch" step.
        seen = self.last_seen.get(q.name, "")
        new = [
            p
            for p in q.recentProgress
            if p["timestamp"] > seen and "addBatch" in p["durationMs"]
        ]
        if not new:
            return  # nothing finished since the last report (e.g. bronze: every 5 min)
        self.last_seen[q.name] = new[-1]["timestamp"]

        parts = [
            f"batches={len(new)}",
            f"kafka_rows={sum(p['numInputRows'] for p in new)}",
            f"slowest={max(p['durationMs']['triggerExecution'] for p in new) / 1000:.1f}s",
        ]
        behind = (new[-1]["sources"][0].get("metrics") or {}).get(
            "maxOffsetsBehindLatest"
        )
        if behind is not None:  # offsets still unread, worst Kafka partition
            parts.append(f"behind={behind}")
        if sink := self.sinks.get(q.name):
            rows, inserted = sink.rows_in, sink.inserted
            parts.append(f"written={rows - self.sink_seen[q.name, 'rows']}")
            parts.append(f"new={inserted - self.sink_seen[q.name, 'new']}")
            self.sink_seen[q.name, "rows"] = rows
            self.sink_seen[q.name, "new"] = inserted
        if new[-1]["stateOperators"]:
            dropped = sum(
                op["numRowsDroppedByWatermark"]
                for p in new
                for op in p["stateOperators"]
            )
            parts.append(f"state={new[-1]['stateOperators'][0]['numRowsTotal']}")
            parts.append(f"late_dropped={dropped}")
        log.info("%-16s %s", q.name, "  ".join(parts))


def main() -> int:
    logging.Formatter.converter = time.gmtime  # log times in UTC, like the bridge
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)sZ %(levelname)-7s %(message)s"
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)

    # First: a missing password should fail here, not after Spark has started
    sinks = {
        "vehicle_position": PostgresSink("silver.vehicle_position", T.VP_COLUMNS),
        "stop_event": PostgresSink("silver.stop_event", T.STOP_EVENT_COLUMNS),
    }

    spark = build_spark("hfp-stream")
    spark.sparkContext.setLogLevel("WARN")

    # After build_spark: PySpark installs its own Ctrl+C handler, ours must win
    stopping = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stopping.set())

    queries = start_queries(spark, sinks)
    monitor = Monitor(queries, sinks)
    log.info(
        "started %s, Kafka %s, checkpoints %s, Ctrl+C to stop",
        ", ".join(q.name for q in queries),
        KAFKA_BOOTSTRAP,
        CHECKPOINT_DIR,
    )

    while not stopping.wait(STATS_INTERVAL_S):
        monitor.report()
        if len(monitor.failed) == len(queries):
            log.error("all queries are dead, exiting")
            break

    # A batch cut off here is simply redone on the next start: the checkpoint has not
    # moved past it, and the sinks tolerate seeing it twice
    log.info("stopping")
    monitor.report()
    for q in queries:
        q.stop()
    spark.stop()
    log.info("stopped")
    return 1 if monitor.failed else 0


if __name__ == "__main__":
    sys.exit(main())
