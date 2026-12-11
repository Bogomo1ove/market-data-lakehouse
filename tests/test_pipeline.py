from io import BytesIO
from unittest.mock import Mock

import pytest
import requests

from app.ingestion import pipeline


def test_pipeline_partial_failure(monkeypatch):

    mock_client = Mock()
    mock_storage = Mock()

    monkeypatch.setattr(
        pipeline,
        "TwelveDataClient",
        Mock(return_value=mock_client)
    )

    monkeypatch.setattr(
        pipeline,
        "S3Storage",
        Mock(return_value=mock_storage)
    )

    # Ни одного объекта для этих инструментов пока нет.
    mock_storage.object_exists.return_value = False

    def mock_load_data(client, symbol, interval, outputsize):

        if symbol == "MSFT":
            raise requests.Timeout("API timeout")

        return [
            {
                "symbol": symbol,
                "datetime": "2026-10-30",
                "open": "270",
                "high": "275",
                "low": "268",
                "close": "272",
                "volume": "1000"
            }
        ]

    monkeypatch.setattr(
        pipeline,
        "load_historical_data",
        mock_load_data
    )

    mock_writer = Mock(return_value=BytesIO())

    monkeypatch.setattr(
        pipeline,
        "write_to_parquet_buffer",
        mock_writer
    )

    with pytest.raises(
        pipeline.PipelineExecutionError,
        match="MSFT"
    ):
        pipeline.run_pipeline(
            symbols=["AAPL", "MSFT", "NVDA"],
            interval="1day",
            outputsize=100
        )

    # AAPL и NVDA успешно обработаны.
    # MSFT завершился ошибкой.
    assert mock_writer.call_count == 2

    assert mock_storage.upload_object.call_count == 2

    uploaded_keys = [
        call.kwargs["key"]
        for call in mock_storage.upload_object.call_args_list
    ]

    assert uploaded_keys == [
        "processed/AAPL_1day.parquet",
        "processed/NVDA_1day.parquet"
    ]

    # HTTP-сессия закрывается даже при частичной ошибке.
    mock_client.close.assert_called_once()


def test_pipeline_empty_symbols(monkeypatch):

    mock_client_factory = Mock()

    monkeypatch.setattr(
        pipeline,
        "TwelveDataClient",
        mock_client_factory
    )

    with pytest.raises(
        ValueError,
        match="Список инструментов не должен быть пустым"
    ):
        pipeline.run_pipeline(
            symbols=[],
            interval="1day",
            outputsize=100
        )

    mock_client_factory.assert_not_called()