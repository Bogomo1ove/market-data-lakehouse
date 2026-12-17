from unittest.mock import Mock

import pytest
from pyiceberg.exceptions import CommitFailedException, RESTError

from app.ingestion import pipeline


@pytest.mark.parametrize(
    "error", [RESTError("catalog unavailable"), OSError("S3"), CommitFailedException()]
)
def test_iceberg_symbol_failure_continues(monkeypatch, error):
    client = Mock()
    storage = Mock()
    storage.get_latest_date.return_value = None
    storage.upsert.side_effect = [error, Mock(rows_inserted=1, rows_updated=0)]
    monkeypatch.setattr(pipeline, "TwelveDataClient", Mock(return_value=client))
    monkeypatch.setattr(pipeline, "IcebergStorage", Mock(return_value=storage))
    monkeypatch.setattr(
        pipeline,
        "load_historical_data",
        lambda **kwargs: [{"symbol": kwargs["symbol"]}],
    )

    with pytest.raises(pipeline.PipelineExecutionError, match=r"\['AAPL'\]"):
        pipeline.run_pipeline(["AAPL", "MSFT"], "1day", 100, backend="iceberg")

    assert storage.upsert.call_count == 2
    assert storage.upsert.call_args.args[0] == [{"symbol": "MSFT"}]
    client.close.assert_called_once()


def test_iceberg_catalog_failure_closes_http_session(monkeypatch):
    client = Mock()
    monkeypatch.setattr(pipeline, "TwelveDataClient", Mock(return_value=client))
    monkeypatch.setattr(pipeline, "IcebergStorage", Mock(side_effect=RESTError()))
    loader = Mock()
    monkeypatch.setattr(pipeline, "load_historical_data", loader)

    with pytest.raises(pipeline.PipelineExecutionError, match="catalog initialization"):
        pipeline.run_pipeline(["AAPL"], "1day", 100, backend="iceberg")

    loader.assert_not_called()
    client.close.assert_called_once()
