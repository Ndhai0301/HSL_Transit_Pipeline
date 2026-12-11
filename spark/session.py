import os
import sys
import time

from pyspark.sql import SparkSession

SPARK_VERSION = "3.5.8"
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}"
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
SHUFFLE_PARTITIONS = 3
STATE_STORE = "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"


def build_spark(app_name: str) -> SparkSession:
    # Python workers must run the same interpreter as the driver (the venv's 3.11),
    # not whatever "python3" is first on PATH: PySpark refuses mismatched versions
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    # Timestamps collected to Python are converted with this process's time zone
    os.environ["TZ"] = "UTC"
    time.tzset()

    utc_jvm = "-Duser.timezone=UTC"
    return (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.jars.packages", KAFKA_PACKAGE)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", utc_jvm)
        .config("spark.executor.extraJavaOptions", utc_jvm)
        .config("spark.sql.shuffle.partitions", SHUFFLE_PARTITIONS)
        .config("spark.sql.streaming.stateStore.providerClass", STATE_STORE)
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.ui.showConsoleProgress", "false")  # no progress bars in logs
        .getOrCreate()
    )
