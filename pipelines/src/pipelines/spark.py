from collections.abc import Iterator
from contextlib import contextmanager

from pyspark.sql import SparkSession


def build_spark_session(
    app_name: str = "multi-agency-triage",
    master: str = "local[*]",
    shuffle_partitions: int = 4,
) -> SparkSession:
    spark = (
        SparkSession.builder.master(master)
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.csv.parser.columnPruning.enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    return spark


@contextmanager
def spark_session(
    app_name: str = "multi-agency-triage",
    master: str = "local[*]",
) -> Iterator[SparkSession]:
    spark = build_spark_session(app_name=app_name, master=master)

    try:
        yield spark
    finally:
        spark.stop()
