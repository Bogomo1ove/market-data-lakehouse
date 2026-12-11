from datetime import date
from unittest.mock import Mock

import polars as pl

from app.ingestion import pipeline
from app.ingestion.client import TwelveDataClient
from app.ingestion.historical_loader import load_historical_data

from app.processing.parquet_reader import get_latest_date
from app.processing.parquet_writer import write_to_parquet


def test_get_latest_date_missing_file(tmp_path):

    file_path = tmp_path / "missing.parquet"

    result = get_latest_date(file_path)

    assert result is None


def test_get_latest_date_existing_file(tmp_path):

    file_path = tmp_path / "AAPL_1day.parquet"

    records = [
        {
            "symbol": "AAPL",
            "datetime": "2026-11-09",
            "open": "270",
            "high": "275",
            "low": "268",
            "close": "272",
            "volume": "1000"
        },
        {
            "symbol": "AAPL",
            "datetime": "2026-11-10",
            "open": "272",
            "high": "276",
            "low": "270",
            "close": "275",
            "volume": "1100"
        }
    ]

    write_to_parquet(records, file_path)

    result = get_latest_date(file_path)

    assert result == date(2026, 11, 10)


def test_client_date_range_without_outputsize(monkeypatch):

    client = TwelveDataClient()

    mock_response = Mock()
    mock_response.status_code = 200
    mock_response.json.return_value = {
        "status": "ok",
        "values": []
    }

    mock_get = Mock(return_value=mock_response)

    monkeypatch.setattr(
        client.session,
        "get",
        mock_get
    )

    try:
        client.get_time_series(
            symbol="AAPL",
            interval="1day",
            outputsize=100,
            start_date="2026-11-03",
            end_date="2026-11-11"
        )

        params = mock_get.call_args.kwargs["params"]

        assert params == {
            "symbol": "AAPL",
            "interval": "1day",
            "start_date": "2026-11-03",
            "end_date": "2026-11-11"
        }

        assert "outputsize" not in params

    finally:
        client.close()


def test_loader_forwards_date_range():

    mock_client = Mock()

    mock_client.get_time_series.return_value = {
        "status": "ok",
        "values": [
            {
                "datetime": "2026-11-10",
                "close": "275.00"
            }
        ]
    }

    records = load_historical_data(
        client=mock_client,
        symbol="AAPL",
        interval="1day",
        outputsize=100,
        start_date="2026-11-03",
        end_date="2026-11-11"
    )

    mock_client.get_time_series.assert_called_once_with(
        symbol="AAPL",
        interval="1day",
        outputsize=100,
        start_date="2026-11-03",
        end_date="2026-11-11"
    )

    assert len(records) == 1
    assert records[0]["symbol"] == "AAPL"


def test_pipeline_incremental_no_new_data(
    monkeypatch,
    tmp_path
):

    mock_client = Mock()

    monkeypatch.setattr(
        pipeline,
        "TwelveDataClient",
        Mock(return_value=mock_client)
    )

    monkeypatch.setattr(
        pipeline,
        "BASE_DIR",
        tmp_path
    )

    # Имитируем уже сохранённую историю
    monkeypatch.setattr(
        pipeline,
        "get_latest_date",
        Mock(return_value=date(2026, 11, 10))
    )

    # API не вернул новых записей
    mock_loader = Mock(return_value=[])

    monkeypatch.setattr(
        pipeline,
        "load_historical_data",
        mock_loader
    )

    mock_writer = Mock()

    monkeypatch.setattr(
        pipeline,
        "write_to_parquet",
        mock_writer
    )

    pipeline.run_pipeline(
        symbols=["AAPL"],
        interval="1day",
        outputsize=100,
        end_date=date(2026, 11, 11)
    )

    # Проверяем правильность окна перекрытия
    mock_loader.assert_called_once_with(
        client=mock_client,
        symbol="AAPL",
        interval="1day",
        outputsize=100,
        start_date="2026-11-03",
        end_date="2026-11-11"
    )

    # Пустые данные не сохраняем
    mock_writer.assert_not_called()

    mock_client.close.assert_called_once()


def test_pipeline_initial_load(
    monkeypatch,
    tmp_path
):

    mock_client = Mock()

    monkeypatch.setattr(
        pipeline,
        "TwelveDataClient",
        Mock(return_value=mock_client)
    )

    monkeypatch.setattr(
        pipeline,
        "BASE_DIR",
        tmp_path
    )

    # Файл ещё не существует
    monkeypatch.setattr(
        pipeline,
        "get_latest_date",
        Mock(return_value=None)
    )

    mock_loader = Mock(return_value=[])

    monkeypatch.setattr(
        pipeline,
        "load_historical_data",
        mock_loader
    )

    pipeline.run_pipeline(
        symbols=["AAPL"],
        interval="1day",
        outputsize=100,
        end_date=date(2026, 11, 11)
    )

    # При первой загрузке даты не передаются
    mock_loader.assert_called_once_with(
        client=mock_client,
        symbol="AAPL",
        interval="1day",
        outputsize=100
    )

    mock_client.close.assert_called_once()