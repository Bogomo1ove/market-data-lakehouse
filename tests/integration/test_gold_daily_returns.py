from uuid import uuid4

import polars as pl
import pytest

from app.analytics.daily_returns import refresh_daily_returns
from app.storage.iceberg_client import IcebergStorage


@pytest.mark.integration
def test_gold_replay_and_historical_price_correction():
    suffix = uuid4().hex
    silver = IcebergStorage(f"market_data.gold_source_test_{suffix}")
    target = f"market_gold.daily_returns_test_{suffix}"
    silver.create_table()

    def quote(day, close):
        return {
            "symbol": "AAPL",
            "datetime": day,
            "open": "100",
            "high": "120",
            "low": "90",
            "close": close,
            "volume": "1000",
        }

    silver.upsert(
        [
            quote("2026-11-27", "100"),
            quote("2026-11-30", "105"),
            quote("2026-12-01", "110.25"),
        ]
    )

    def refresh():
        return refresh_daily_returns(
            source_identifier=silver.identifier, target_identifier=target
        )

    def read_gold():
        table = silver.catalog.load_table(target)
        data = pl.from_arrow(table.scan().to_arrow()).sort("datetime")
        return table.current_snapshot().snapshot_id, data["daily_return"].to_list()

    assert refresh() == 3
    snapshot, values = read_gold()
    assert values == [None, pytest.approx(0.05), pytest.approx(0.05)]
    assert refresh() == 3
    assert read_gold()[0] == snapshot

    silver.upsert([quote("2026-11-30", "110")])
    assert refresh() == 3
    corrected_snapshot, corrected = read_gold()
    assert corrected_snapshot != snapshot
    assert corrected == [None, pytest.approx(0.10), pytest.approx(110.25 / 110 - 1)]
