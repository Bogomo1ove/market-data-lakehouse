from datetime import UTC, date, datetime
from io import BytesIO
from unittest.mock import Mock

import polars as pl

from app.processing.trading_calendar import completed_sessions
from scripts.check_ohlcv_completeness import parquet_trading_dates


def test_thanksgiving_and_weekend_excluded_and_early_close_respected():
    start, end = date(2026, 11, 25), date(2026, 11, 29)
    assert completed_sessions(
        start, end, as_of=datetime(2026, 11, 27, 17, 59, tzinfo=UTC)
    ) == {date(2026, 11, 25)}
    assert completed_sessions(
        start, end, as_of=datetime(2026, 11, 27, 18, 0, tzinfo=UTC)
    ) == {date(2026, 11, 25), date(2026, 11, 27)}


def test_parquet_diagnostic_reads_only_requested_symbol_and_range():
    data = BytesIO()
    pl.DataFrame(
        {
            "symbol": ["AAPL", "AAPL", "AAPL", "MSFT"],
            "datetime": [
                date(2026, 11, 24),
                date(2026, 11, 25),
                date(2026, 11, 25),
                date(2026, 11, 27),
            ],
        }
    ).write_parquet(data)
    data.seek(0)
    storage = Mock()
    storage.download_object.return_value = data
    assert parquet_trading_dates(
        storage, "AAPL", date(2026, 11, 25), date(2026, 11, 27)
    ) == {date(2026, 11, 25)}
