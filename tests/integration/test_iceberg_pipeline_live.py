import json
import logging
from datetime import date
from unittest.mock import Mock, call
from uuid import uuid4

import pytest

from app.ingestion import pipeline
from app.storage.iceberg_client import IcebergStorage


@pytest.mark.integration
def test_pipeline_inserts_corrects_and_replays_quotes(monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger="app.ingestion.metrics")
    identifier = f"market_data.ohlcv_pipeline_test_{uuid4().hex}"
    print(f"\nIsolated table: {identifier}", flush=True)
    storage = IcebergStorage(identifier)
    storage.create_table()

    def row(day, close):
        return {
            "datetime": day,
            "open": "100",
            "high": "110",
            "low": "90",
            "close": close,
            "volume": "1000",
        }

    changes = [
        row("2026-12-09", "104"),
        row("2026-12-09", "105"),
        row("2026-12-10", "106"),
    ]
    client = Mock()
    client.get_time_series.side_effect = [
        {"values": [row("2026-12-09", "101")]},
        {"values": changes},
        {"values": changes},
        {"values": []},
    ]
    monkeypatch.setattr(pipeline, "TwelveDataClient", Mock(return_value=client))

    def run():
        pipeline.run_pipeline(
            ["AAPL"],
            "1day",
            100,
            backend="iceberg",
            iceberg_table=identifier,
            end_date=date(2026, 12, 10),
        )

    run()
    assert storage.get_latest_date("AAPL") == date(2026, 12, 9)
    assert storage.get_latest_date("MSFT") is None
    run()
    current = storage.load_table()
    assert storage.get_trading_dates(
        "AAPL", date(2026, 12, 10), date(2026, 12, 10)
    ) == {date(2026, 12, 10)}
    assert (
        storage.get_trading_dates("MSFT", date(2026, 12, 9), date(2026, 12, 10))
        == set()
    )
    snapshot_id = current.current_snapshot().snapshot_id
    run()
    run()
    current = storage.load_table()
    assert current.current_snapshot().snapshot_id == snapshot_id
    rows = sorted(
        current.scan().to_arrow().to_pylist(), key=lambda row: row["datetime"]
    )
    assert [(r["symbol"], r["datetime"], r["close"]) for r in rows] == [
        ("AAPL", date(2026, 12, 9), 105.0),
        ("AAPL", date(2026, 12, 10), 106.0),
    ]
    assert client.get_time_series.call_args_list == [
        call(symbol="AAPL", interval="1day", outputsize=100),
        call(
            symbol="AAPL",
            interval="1day",
            outputsize=100,
            start_date="2026-12-02",
            end_date="2026-12-10T23:59:59",
        ),
        call(
            symbol="AAPL",
            interval="1day",
            outputsize=100,
            start_date="2026-12-03",
            end_date="2026-12-10T23:59:59",
        ),
        call(
            symbol="AAPL",
            interval="1day",
            outputsize=100,
            start_date="2026-12-03",
            end_date="2026-12-10T23:59:59",
        ),
    ]

    with pytest.raises(ValueError, match="обязательные колонки"):
        storage.upsert([{"symbol": "AAPL", "datetime": "2026-12-09"}])
    assert storage.load_table().current_snapshot().snapshot_id == snapshot_id

    events = [
        json.loads(record.getMessage())
        for record in caplog.records
        if record.name == "app.ingestion.metrics"
    ]
    runs = [event for event in events if event["event"] == "pipeline_finished"]
    assert [
        (run["rows_received"], run["rows_inserted"], run["rows_updated"])
        for run in runs
    ] == [(1, 1, 0), (3, 1, 1), (3, 0, 0), (0, 0, 0)]
    assert len({run["run_id"] for run in runs}) == 4
