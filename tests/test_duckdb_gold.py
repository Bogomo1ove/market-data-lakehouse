from datetime import UTC, date, datetime
from math import prod
from statistics import stdev

import pyarrow as pa
import pytest

from app.processing.trading_calendar import completed_sessions


def test_gold_analytics_uses_calendar_and_surfaces_incomplete_windows():
    duckdb = pytest.importorskip("duckdb")
    from app.analytics.duckdb_gold import daily_metrics, period_summary

    as_of = datetime(2026, 12, 17, tzinfo=UTC)
    sessions = sorted(
        completed_sessions(date(2026, 11, 2), date(2026, 12, 16), as_of=as_of)
    )
    start, gap, after_gap, end = sessions[19:23]
    msft_returns = [0.02 if index % 2 else -0.01 for index in range(len(sessions))]
    rows = [
        {
            "symbol": "AAPL",
            "datetime": day,
            "close": 100.0,
            "daily_return": None if day == after_gap else 0.01,
        }
        for day in sessions
        if day != gap
    ] + [
        {"symbol": "MSFT", "datetime": day, "close": 100.0, "daily_return": value}
        for day, value in zip(sessions, msft_returns, strict=True)
    ]

    with duckdb.connect() as connection:
        connection.register("gold_returns", pa.Table.from_pylist(rows))
        daily = daily_metrics(connection, ["AAPL", "MSFT"], start, end, as_of=as_of)
        summary = {
            row["symbol"]: row for row in period_summary(connection, daily).to_pylist()
        }

    by_session = {
        (row["symbol"], row["session_date"]): row for row in daily.to_pylist()
    }
    aapl_gap = by_session["AAPL", gap]
    assert aapl_gap["missing_quote"] is True
    assert aapl_gap["daily_return"] is None
    assert by_session["AAPL", after_gap]["missing_quote"] is False
    assert by_session["AAPL", start]["cumulative_return"] == pytest.approx(0.01)
    assert by_session["AAPL", end]["cumulative_return"] is None
    assert by_session["AAPL", end]["volatility_20d"] is None
    assert summary["AAPL"]["expected_sessions"] == 4
    assert summary["AAPL"]["missing_quotes"] == 1
    assert summary["AAPL"]["missing_returns"] == 2
    assert summary["AAPL"]["period_return"] is None
    assert by_session["MSFT", start]["observations_20d"] == 20
    assert by_session["MSFT", start]["volatility_20d"] == pytest.approx(
        stdev(msft_returns[:20])
    )
    assert summary["MSFT"]["period_return"] == pytest.approx(
        prod(1 + value for value in msft_returns[19:23]) - 1
    )


def test_gold_analytics_returns_empty_report_for_weekend():
    duckdb = pytest.importorskip("duckdb")
    from app.analytics.duckdb_gold import daily_metrics, period_summary

    with duckdb.connect() as connection:
        connection.register(
            "gold_returns",
            pa.table(
                {
                    "symbol": pa.array([], pa.string()),
                    "datetime": pa.array([], pa.date32()),
                    "close": pa.array([], pa.float64()),
                    "daily_return": pa.array([], pa.float64()),
                }
            ),
        )
        daily = daily_metrics(
            connection,
            ["AAPL"],
            date(2026, 12, 12),
            date(2026, 12, 13),
            as_of=datetime(2026, 12, 17, tzinfo=UTC),
        )
        assert daily.num_rows == 0
        assert period_summary(connection, daily).num_rows == 0
