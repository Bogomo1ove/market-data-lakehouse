from datetime import date
from unittest.mock import Mock

import pytest

from app.ingestion import pipeline


@pytest.mark.parametrize("returned_date", ["2025-11-28", "2025-12-01"])
def test_backfill_uses_explicit_range_and_rejects_outside_rows(
    monkeypatch, returned_date
):
    client = Mock()
    storage = Mock()
    storage.upsert.return_value = Mock(rows_inserted=1, rows_updated=0)
    monkeypatch.setattr(pipeline, "TwelveDataClient", Mock(return_value=client))
    monkeypatch.setattr(pipeline, "IcebergStorage", Mock(return_value=storage))
    row = {"symbol": "AAPL", "datetime": returned_date}
    loader = Mock(return_value=[row])
    monkeypatch.setattr(pipeline, "load_historical_data", loader)

    def run():
        pipeline.run_pipeline(
            ["AAPL"],
            "1day",
            100,
            backend="iceberg",
            start_date=date(2025, 11, 28),
            end_date=date(2025, 11, 28),
        )

    if returned_date == "2025-11-28":
        run()
        storage.upsert.assert_called_once_with([row])
    else:
        with pytest.raises(pipeline.PipelineExecutionError, match="AAPL"):
            run()
        storage.upsert.assert_not_called()

    storage.get_latest_date.assert_not_called()
    loader.assert_called_once_with(
        client=client,
        symbol="AAPL",
        interval="1day",
        outputsize=100,
        start_date="2025-11-28T00:00:00",
        end_date="2025-11-28T23:59:59",
    )


@pytest.mark.parametrize("end", [None, date(2024, 12, 31), date(2025, 4, 1)])
def test_invalid_backfill_stops_before_api_access(monkeypatch, end):
    client = Mock()
    monkeypatch.setattr(pipeline, "TwelveDataClient", client)
    with pytest.raises(ValueError, match="Backfill"):
        pipeline.run_pipeline(
            ["AAPL"],
            "1day",
            100,
            backend="iceberg",
            start_date=date(2025, 1, 1),
            end_date=end,
        )
    client.assert_not_called()
