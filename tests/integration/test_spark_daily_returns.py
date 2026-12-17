import os
import shutil
import sys
from datetime import date

import pytest


@pytest.mark.integration
def test_spark_sql_skips_weekend_but_keeps_missing_session(monkeypatch):
    pytest.importorskip("pyspark")
    if not os.environ.get("JAVA_HOME") and not shutil.which("java"):
        pytest.skip("Spark requires Java")

    from app.analytics.spark_daily_returns import daily_returns_sql, local_spark

    monkeypatch.setenv("PYSPARK_PYTHON", sys.executable)
    spark = local_spark().getOrCreate()
    try:
        friday, monday, tuesday, wednesday = (
            date(2026, 12, 4),
            date(2026, 12, 7),
            date(2026, 12, 8),
            date(2026, 12, 9),
        )
        quotes = spark.createDataFrame(
            [
                ("AAPL", friday, 100.0),
                ("AAPL", monday, 105.0),
                ("MSFT", tuesday, 200.0),
                ("AAPL", wednesday, 110.0),
            ],
            "symbol string, datetime date, close double",
        )
        rows = {
            (row.symbol, row.datetime): row
            for row in daily_returns_sql(
                quotes, [friday, monday, tuesday, wednesday]
            ).collect()
        }
        assert rows["AAPL", monday].previous_session == friday
        assert rows["AAPL", monday].daily_return == pytest.approx(0.05)
        assert rows["AAPL", wednesday].previous_session == tuesday
        assert rows["AAPL", wednesday].previous_close is None
        assert rows["AAPL", wednesday].daily_return is None
    finally:
        spark.stop()
