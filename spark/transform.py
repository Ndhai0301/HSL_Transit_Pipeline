from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import MapType, StringType, StructField, StructType

WATERMARK = "2 minutes"
DEDUP_KEY = ["oper", "veh", "tst"]
EVENT_TYPES = ("VP", "ARR", "DEP")

TOPIC_EVENT = 5
TOPIC_NEXT_STOP = 13

ENVELOPE_SCHEMA = StructType(
    [
        StructField("topic", StringType()),
        StructField("payload", StringType()),
        StructField("received_at", StringType()),
    ]
)

PAYLOAD_FIELDS = [
    "desi", "dir", "oper", "veh", "tst", "spd", "hdg", "lat", "long", "acc", "dl", "odo",
    "drst", "oday", "jrn", "line", "start", "loc", "stop", "route", "occu", "ttarr", "ttdep",
]  # fmt: skip

PAYLOAD_SCHEMA = MapType(
    StringType(), StructType([StructField(f, StringType()) for f in PAYLOAD_FIELDS])
)

VP_COLUMNS = [
    "oper", "veh", "tst", "received_at", "route", "desi", "dir", "oday", "start_time",
    "jrn", "line", "lat", "lon", "loc", "spd", "hdg", "acc", "dl", "odo", "drst", "occu",
    "next_stop",
]  # fmt: skip

STOP_EVENT_COLUMNS = [
    "event_type", "oper", "veh", "tst", "received_at", "route", "desi", "dir", "oday",
    "start_time", "jrn", "line", "stop_id", "ttarr", "ttdep", "dl", "lat", "lon", "loc",
    "odo", "drst",
]  # fmt: skip


def _body(name: str) -> Column:
    return F.col(f"body.{name}")


def _topic_part(index: int) -> Column:
    # F.get: 0-based, null when out of range or when topic is null (never raises)
    return F.get(F.split("topic", "/"), index)


def _silver_expressions() -> dict[str, Column]:
    """Every silver column, typed and named as in the warehouse tables."""
    return {
        "event_type": F.col("event_type"),
        "oper": _body("oper").cast("smallint"),
        "veh": _body("veh").cast("int"),
        # ISO 8601 with Z; the session time zone is UTC
        "tst": _body("tst").cast("timestamp"),
        "received_at": F.col("received_at"),
        "route": _body("route"),  # text: 1009TX, 100HC5 (issues 13, 14)
        "desi": _body("desi"),
        # Values outside the table's CHECK become null: the row is kept, the batch survives
        "dir": F.when(_body("dir").isin("1", "2"), _body("dir").cast("smallint")),
        "oday": _body("oday").cast("date"),  # Helsinki operating day, kept as a date
        "start_time": F.when(_body("start").rlike(r"^\d{2}:\d{2}$"), _body("start")),
        "jrn": _body("jrn").cast("int"),
        "line": _body("line").cast("int"),
        "lat": _body("lat").cast("double"),
        "lon": _body("long").cast("double"),  # payload calls it "long"
        "loc": _body("loc"),
        "spd": _body("spd").cast("float"),
        "hdg": _body("hdg").cast("smallint"),
        "acc": _body("acc").cast("float"),  # implausible values kept as-is (issue 6)
        "dl": _body("dl").cast("int"),
        "odo": _body("odo").cast("int"),
        "drst": _body("drst").cast("smallint"),
        "occu": _body("occu").cast("smallint"),
        "next_stop": _topic_part(TOPIC_NEXT_STOP),  # VP: from the topic
        # ARR/DEP: from the payload, never from the topic (issue 9)
        "stop_id": _body("stop"),
        "ttarr": _body("ttarr").cast("timestamp"),
        "ttdep": _body("ttdep").cast("timestamp"),
    }


def _select(df: DataFrame, columns: list[str]) -> DataFrame:
    exprs = _silver_expressions()
    return df.select(*[exprs[c].alias(c) for c in columns])


def parse_envelope(df: DataFrame) -> DataFrame:
    env = F.from_json(F.col("value").cast("string"), ENVELOPE_SCHEMA)
    return (
        df.withColumn("_env", env)
        .withColumn("topic", F.col("_env.topic"))
        .withColumn("payload", F.col("_env.payload"))
        .withColumn("received_at", F.col("_env.received_at").cast("timestamp"))
        .drop("_env")
    )


def to_bronze(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.to_date("timestamp").alias("ingest_date"),
        F.coalesce(F.upper(_topic_part(TOPIC_EVENT)), F.lit("unknown")).alias(
            "event_type"
        ),
    )


def parse_payload(df: DataFrame) -> DataFrame:
    df = (
        df.withColumn("_m", F.from_json("payload", PAYLOAD_SCHEMA))
        .withColumn("event_type", F.map_keys("_m").getItem(0))
        .withColumn("body", F.element_at("_m", F.col("event_type")))
    )
    missing_key = (
        _body("oper").cast("smallint").isNull()
        | _body("veh").cast("int").isNull()
        | _body("tst").cast("timestamp").isNull()
    )
    missing_stop = F.col("event_type").isin("ARR", "DEP") & _body("stop").isNull()
    error = (
        F.when(
            F.col("topic").isNull()
            | F.col("payload").isNull()
            | F.col("received_at").isNull(),
            "bad_envelope",
        )
        .when(
            F.col("_m").isNull()
            | (F.size("_m") != 1)
            | ~F.col("event_type").isin(*EVENT_TYPES),
            "bad_payload",
        )
        .when(missing_key | missing_stop, "missing_fields")
    )  # no otherwise(): valid rows keep error = null
    return df.withColumn("error", error).drop("_m")


def to_vehicle_position(df: DataFrame) -> DataFrame:
    valid_vp = (F.col("event_type") == "VP") & F.col("error").isNull()
    return _select(df.filter(valid_vp), VP_COLUMNS)


def to_stop_event(df: DataFrame) -> DataFrame:
    valid = F.col("event_type").isin("ARR", "DEP") & F.col("error").isNull()
    return _select(df.filter(valid), STOP_EVENT_COLUMNS)


def to_dlq(df: DataFrame) -> DataFrame:
    """key + value, ready for the Kafka sink; value keeps the original record untouched."""
    return df.filter(F.col("error").isNotNull()).select(
        F.col("key"),
        F.to_json(
            F.struct(
                F.col("error"),
                F.struct("partition", "offset").alias("source"),
                F.col("value").cast("string").alias("value"),
            )
        ).alias("value"),
    )


def dedup_vp(df: DataFrame) -> DataFrame:
    """Drop the 4x source copies of each VP.

    Stream: state is kept per key for WATERMARK, so it stays small; VP older than the
    watermark are dropped (bronze still has them). Batch (e.g. rebuilding silver from
    bronze): Spark 3.5 rejects dropDuplicatesWithinWatermark there, and a plain
    dropDuplicates over the whole batch is the same result.
    """
    if df.isStreaming:
        return df.withWatermark("tst", WATERMARK).dropDuplicatesWithinWatermark(
            DEDUP_KEY
        )
    return df.dropDuplicates(DEDUP_KEY)
