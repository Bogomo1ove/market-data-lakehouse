import gzip
import json
from unittest.mock import Mock

import pytest

from app.ingestion import pipeline
from app.ingestion.historical_loader import load_historical_data
from app.storage.bronze import BronzeStorage


def test_archive_preserves_response_before_record_validation():
    storage = Mock()
    client = Mock()
    response = {"meta": {"exchange": "NASDAQ"}, "values": ["bad-row"]}
    client.get_time_series.return_value = response

    with pytest.raises(ValueError, match="record_must_be_object"):
        load_historical_data(
            client,
            "AAPL",
            start_date="2026-12-09",
            end_date="2026-12-10",
            archive_response=BronzeStorage(storage).save,
        )

    data, key = storage.upload_object.call_args.args
    archive = json.loads(gzip.decompress(data.getvalue()))
    assert key.startswith("bronze/twelve_data/time_series/received_date=")
    assert archive["response"] == response
    assert archive["request"] == {
        "symbol": "AAPL",
        "interval": "1day",
        "start_date": "2026-12-09",
        "end_date": "2026-12-10",
    }


def test_failed_archive_blocks_only_affected_symbol(monkeypatch):
    client = Mock()
    client.get_time_series.return_value = {"values": [{"datetime": "2026-12-09"}]}
    iceberg = Mock()
    iceberg.upsert.return_value = Mock(rows_inserted=1, rows_updated=0)
    iceberg.get_latest_date.return_value = None
    storage = Mock()
    storage.upload_object.side_effect = [OSError("write failed"), None]
    monkeypatch.setattr(pipeline, "TwelveDataClient", lambda **_: client)
    monkeypatch.setattr(pipeline, "IcebergStorage", lambda _: iceberg)
    monkeypatch.setattr(pipeline, "BronzeStorage", lambda: BronzeStorage(storage))

    with pytest.raises(pipeline.PipelineExecutionError, match=r"\['AAPL'\]"):
        pipeline.run_pipeline(
            ["AAPL", "MSFT"], "1day", 100, backend="iceberg", archive_bronze=True
        )

    assert storage.upload_object.call_count == 2
    iceberg.upsert.assert_called_once_with(
        [{"datetime": "2026-12-09", "symbol": "MSFT"}]
    )
