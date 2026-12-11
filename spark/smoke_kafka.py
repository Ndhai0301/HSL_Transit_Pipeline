import sys

from pyspark.sql import functions as F

from spark.session import KAFKA_BOOTSTRAP, build_spark

TOPIC = "hfp.raw"


def main() -> int:
    spark = build_spark("smoke-kafka")
    spark.sparkContext.setLogLevel("WARN")

    df = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
        .select(
            F.col("key").cast("string").alias("key"),
            "partition",
            "offset",
            "timestamp",
            F.col("value").cast("string").alias("value"),
        )
        .cache()
    )

    total = df.count()
    print(f"\n{TOPIC} via {KAFKA_BOOTSTRAP}: {total} records")
    if total == 0:
        print("Topic is empty: run the bridge for a few minutes first.")
        spark.stop()
        return 1

    print("\nPer partition (end_offset should equal kafka-get-offsets): ")
    (
        df.groupBy("partition")
        .agg(
            F.count("*").alias("rows"),
            F.min("offset").alias("first_offset"),
            (F.max("offset") + 1).alias("end_offset"),
            F.min("timestamp").alias("first_ts_utc"),
            F.max("timestamp").alias("last_ts_utc"),
        )
        .orderBy("partition")
        .show(truncate=False)
    )

    per_key = df.groupBy("key").agg(F.countDistinct("partition").alias("partitions"))
    n_keys = per_key.count()
    spread = per_key.filter("partitions > 1")
    n_spread = spread.count()
    print(f"Keys: {n_keys}, in more than one partition: {n_spread}")
    if n_spread:
        spread.show(10, truncate=False)

    print("Sample records:")
    df.select("key", "partition", "offset", "timestamp", "value").show(
        3, truncate=150, vertical=True
    )

    spark.stop()
    return 0 if n_spread == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
