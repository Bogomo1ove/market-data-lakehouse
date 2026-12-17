from datetime import UTC, date, datetime

import polars as pl
import pytest

from app.analytics.daily_returns import calculate_daily_returns


def test_returns_use_previous_completed_session_for_same_symbol():
    quotes = pl.DataFrame(
        [
            ("AAPL", date(2026, 12, 2), 120.0),
            ("AAPL", date(2026, 11, 27), 105.0),
            ("AAPL", date(2026, 11, 25), 100.0),
            ("AAPL", date(2026, 11, 30), 110.25),
            ("AAPL", date(2026, 12, 3), 125.0),
            ("MSFT", date(2026, 12, 1), 200.0),
        ],
        schema=["symbol", "datetime", "close"],
        orient="row",
    )
    result = calculate_daily_returns(
        quotes, as_of=datetime(2026, 12, 3, 19, tzinfo=UTC)
    )
    rows = {(r["symbol"], r["datetime"]): r for r in result.to_dicts()}
    assert rows["AAPL", date(2026, 11, 25)]["daily_return"] is None
    assert rows["AAPL", date(2026, 11, 27)]["daily_return"] == pytest.approx(0.05)
    assert rows["AAPL", date(2026, 11, 30)]["daily_return"] == pytest.approx(0.05)
    after_gap = rows["AAPL", date(2026, 12, 2)]
    assert after_gap["previous_session"] == date(2026, 12, 1)
    assert after_gap["previous_close"] is None
    assert after_gap["daily_return"] is None
    assert ("AAPL", date(2026, 12, 3)) not in rows


def test_duplicate_silver_keys_reject_refresh():
    quote = {"symbol": "AAPL", "datetime": date(2026, 11, 25), "close": 100.0}
    with pytest.raises(ValueError, match="duplicate"):
        calculate_daily_returns(
            pl.DataFrame([quote, quote]), as_of=datetime(2026, 12, 3, tzinfo=UTC)
        )
