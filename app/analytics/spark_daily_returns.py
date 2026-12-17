import argparse
import os
import sys
from datetime import UTC, date, datetime, timedelta
from math import isclose

import pyarrow as pa
from pyiceberg.table import Table
from pyspark.sql import DataFrame, SparkSession

from app.common import config
from app.processing.trading_calendar import completed_sessions
from app.storage.iceberg_client import create_catalog

ICEBERG_PACKAGES = ",".join(
    f"org.apache.iceberg:{name}:1.11.0"
    for name in ("iceberg-spark-runtime-3.5_2.12", "iceberg-aws-bundle")
)


def local_spark() -> SparkSession.Builder:
    return (
        SparkSession.builder.master("local[2]")
        .appName("market-data-iceberg-check")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.eventLog.enabled", "false")
        .config(
            "spark.redaction.regex", "(?i)secret|password|token|credential|access.key"
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
    )


def iceberg_spark(jars: str | None) -> SparkSession:
    builder = local_spark()
    if jars:
        builder.config("spark.jars", jars)
    else:
        builder.config("spark.jars.packages", ICEBERG_PACKAGES)
        builder.config(
            "spark.jars.repositories", "https://repo.maven.apache.org/maven2"
        )
    spark = builder.getOrCreate()
    properties = {
        "": "org.apache.iceberg.spark.SparkCatalog",
        "type": "rest",
        "uri": config.ICEBERG_CATALOG_URI,
        "warehouse": config.ICEBERG_WAREHOUSE,
        "rest.auth.type": "oauth2",
        "oauth2-server-uri": config.ICEBERG_OAUTH2_URI,
        "credential": f"{config.S3_ACCESS_KEY}:{config.S3_SECRET_KEY}",
        "io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "s3.endpoint": config.S3_ENDPOINT_URL,
        "s3.access-key-id": config.S3_ACCESS_KEY,
        "s3.secret-access-key": config.S3_SECRET_KEY,
        "s3.path-style-access": "true",
        "client.region": config.S3_REGION,
    }
    catalog = "spark.sql.catalog.lakehouse"
    for key, value in properties.items():
        spark.conf.set(f"{catalog}.{key}" if key else catalog, value)
    return spark


def daily_returns_sql(quotes: DataFrame, sessions: list[date]) -> DataFrame:
    spark = quotes.sparkSession
    spark.createDataFrame(
        [(day,) for day in sessions], "datetime date"
    ).createOrReplaceTempView("return_sessions")
    quotes.select("symbol", "datetime", "close").createOrReplaceTempView(
        "return_quotes"
    )
    return spark.sql("""
        WITH calendar AS (
            SELECT datetime, LAG(datetime) OVER (ORDER BY datetime) AS previous_session
            FROM return_sessions
        )
        SELECT quote.symbol,
               quote.datetime,
               quote.close,
               calendar.previous_session,
               previous.close AS previous_close,
               quote.close / previous.close - 1 AS daily_return
        FROM return_quotes AS quote
        JOIN calendar ON quote.datetime = calendar.datetime
        LEFT JOIN return_quotes AS previous
            ON quote.symbol = previous.symbol
            AND previous.datetime = calendar.previous_session
        """)


def spark_snapshot(spark: SparkSession, table: Table, snapshot_id: int) -> DataFrame:
    identifier = ".".join("`" + part.replace("`", "``") + "`" for part in table.name())
    return spark.read.option("snapshot-id", str(snapshot_id)).table(
        f"lakehouse.{identifier}"
    )


def assert_same_rows(expected: pa.Table, actual: DataFrame, label: str) -> None:
    arrow_types = {
        pa.string(): "string",
        pa.large_string(): "string",
        pa.date32(): "date",
        pa.float64(): "double",
        pa.int64(): "bigint",
    }
    expected_schema = [
        (field.name, arrow_types[field.type]) for field in expected.schema
    ]
    actual_schema = [
        (field.name, field.dataType.simpleString()) for field in actual.schema
    ]
    if expected_schema != actual_schema:
        raise ValueError(f"{label}: expected {expected_schema}, got {actual_schema}")
    expected_rows = expected.sort_by(
        [("symbol", "ascending"), ("datetime", "ascending")]
    ).to_pylist()
    actual_rows = actual.orderBy("symbol", "datetime").collect()
    if len(expected_rows) != len(actual_rows):
        raise ValueError(
            f"{label}: expected {len(expected_rows)} rows, got {len(actual_rows)}"
        )
    for expected_row, actual_row in zip(expected_rows, actual_rows, strict=True):
        for name, value in expected_row.items():
            actual_value = actual_row[name]
            if isinstance(value, float) and isinstance(actual_value, float):
                equal = isclose(value, actual_value, rel_tol=1e-12, abs_tol=1e-12)
            else:
                equal = value == actual_value
            if not equal:
                raise ValueError(
                    f"{label}: {expected_row['symbol']} {expected_row['datetime']} "
                    f"column={name}: expected={value}, got={actual_value}"
                )
    dates = [row["datetime"] for row in expected_rows]
    interval = f" ({min(dates)} to {max(dates)})" if dates else ""
    print(f"{label}: schema and {len(expected_rows)} rows match{interval}")


def verify_daily_returns(spark: SparkSession, silver: Table, gold: Table) -> None:
    silver_snapshot = silver.current_snapshot()
    gold_snapshot = gold.current_snapshot()
    if (
        silver_snapshot is None
        or gold_snapshot is None
        or gold_snapshot.summary is None
    ):
        raise ValueError("Silver and Gold must have a published snapshot")
    source_id = gold_snapshot.summary.get("source_snapshot_id")
    source_table = gold_snapshot.summary.get("source_table")
    if source_id is None or source_table != ".".join(silver.name()):
        raise ValueError("Gold snapshot must identify the selected Silver source")

    silver_rows = silver.scan(snapshot_id=silver_snapshot.snapshot_id).to_arrow()
    gold_rows = gold.scan(snapshot_id=gold_snapshot.snapshot_id).to_arrow()
    assert_same_rows(
        silver_rows,
        spark_snapshot(spark, silver, silver_snapshot.snapshot_id),
        "Silver",
    )
    assert_same_rows(
        gold_rows, spark_snapshot(spark, gold, gold_snapshot.snapshot_id), "Gold"
    )

    source_quotes = spark_snapshot(spark, silver, int(source_id))
    bounds = source_quotes.selectExpr(
        "min(datetime) AS first", "max(datetime) AS last"
    ).first()
    if bounds is None or bounds.first is None or bounds.last is None:
        raise ValueError("Gold source snapshot has no dated quotes")
    sessions = sorted(
        completed_sessions(
            bounds.first - timedelta(days=14),
            bounds.last,
            as_of=datetime.fromtimestamp(gold_snapshot.timestamp_ms / 1000, tz=UTC),
        )
    )
    assert_same_rows(
        gold_rows, daily_returns_sql(source_quotes, sessions), "Spark SQL returns"
    )
    print(
        f"Gold snapshot {gold_snapshot.snapshot_id}, source Silver snapshot {source_id}"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare Spark SQL and Iceberg Gold")
    parser.add_argument("--silver", default=config.ICEBERG_TABLE)
    parser.add_argument("--gold", default=config.GOLD_DAILY_RETURNS_TABLE)
    parser.add_argument("--jars", help="Comma-separated local Iceberg JAR paths")
    args = parser.parse_args()
    catalog = create_catalog()
    silver, gold = catalog.load_table(args.silver), catalog.load_table(args.gold)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = iceberg_spark(args.jars)
    try:
        spark.sparkContext.setLogLevel("WARN")
        verify_daily_returns(spark, silver, gold)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
