from datetime import date
from unittest.mock import Mock
from io import BytesIO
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


def test_pipeline_incremental_no_new_data(monkeypatch):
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

    # Имитируем существующий Parquet-файл в S3.
    mock_storage.object_exists.return_value = True

    existing_df = pl.DataFrame({
        "symbol": ["AAPL"],
        "datetime": [date(2026, 11, 10)],
        "open": [270.0],
        "high": [275.0],
        "low": [268.0],
        "close": [272.0],
        "volume": [1000],
    })

    parquet_buffer = BytesIO()
    existing_df.write_parquet(parquet_buffer)
    parquet_buffer.seek(0)

    mock_storage.download_object.return_value = parquet_buffer

    # API не вернул новых записей.
    mock_loader = Mock(return_value=[])

    monkeypatch.setattr(
        pipeline,
        "load_historical_data",
        mock_loader
    )

    mock_writer = Mock()

    monkeypatch.setattr(
        pipeline,
        "write_to_parquet_buffer",
        mock_writer
    )

    pipeline.run_pipeline(
        symbols=["AAPL"],
        interval="1day",
        outputsize=100,
        end_date=date(2026, 11, 11)
    )

    # Проверяем правильность окна перекрытия.
    mock_loader.assert_called_once_with(
        client=mock_client,
        symbol="AAPL",
        interval="1day",
        outputsize=100,
        start_date="2026-11-03",
        end_date="2026-11-11T23:59:59"
    )

    # Проверяем чтение существующего объекта из S3.
    mock_storage.object_exists.assert_called_once_with(
        "processed/AAPL_1day.parquet"
    )

    mock_storage.download_object.assert_called_once_with(
        "processed/AAPL_1day.parquet"
    )

    # Пустые данные не сохраняем.
    mock_writer.assert_not_called()
    mock_storage.upload_object.assert_not_called()

    mock_client.close.assert_called_once()


def test_pipeline_initial_load_no_data(monkeypatch):

    mock_client = Mock()

    monkeypatch.setattr(
        pipeline,
        "TwelveDataClient",
        Mock(return_value=mock_client)
    )

    mock_storage = Mock()
    mock_storage.object_exists.return_value = False

    monkeypatch.setattr(
        pipeline,
        "S3Storage",
        Mock(return_value=mock_storage)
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

    # Поскольку API не вернул данные, загрузки в S3 быть не должно
    mock_storage.upload_object.assert_not_called()
    mock_storage.object_exists.assert_called_once_with(
        "processed/AAPL_1day.parquet"
    )

    # HTTP-сессия должна закрыться
    mock_client.close.assert_called_once()


def test_pipeline_initial_then_incremental_merge(monkeypatch):
    client = Mock()
    storage = Mock()
    monkeypatch.setattr(pipeline, "TwelveDataClient", Mock(return_value=client))
    monkeypatch.setattr(pipeline, "S3Storage", Mock(return_value=storage))
    storage.object_exists.side_effect = [False, True]

    def record(day, close):
        return {
            "symbol": "AAPL", "datetime": day,
            "open": "100", "high": "110", "low": "90",
            "close": close, "volume": "1000",
        }

    initial = record("2026-11-09", "101")
    corrected = record("2026-11-09", "105")
    added = record("2026-11-10", "106")
    loader = Mock(side_effect=[[initial], [corrected, added]])
    monkeypatch.setattr(pipeline, "load_historical_data", loader)

    pipeline.run_pipeline(["AAPL"], "1day", 100, end_date=date(2026, 11, 10))
    first_buffer = storage.upload_object.call_args.kwargs["data"]
    assert pl.read_parquet(first_buffer).height == 1
    first_buffer.seek(0)
    storage.download_object.return_value = first_buffer

    pipeline.run_pipeline(["AAPL"], "1day", 100, end_date=date(2026, 11, 10))
    loader.assert_called_with(
        client=client, symbol="AAPL", interval="1day", outputsize=100,
        start_date="2026-11-02", end_date="2026-11-10T23:59:59",
    )
    result = pl.read_parquet(storage.upload_object.call_args.kwargs["data"])
    assert result["datetime"].to_list() == [date(2026, 11, 9), date(2026, 11, 10)]
    assert result["close"].to_list() == [105.0, 106.0]
    assert storage.upload_object.call_count == 2
    assert client.close.call_count == 2
