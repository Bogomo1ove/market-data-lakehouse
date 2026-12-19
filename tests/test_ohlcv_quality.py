import logging
from unittest.mock import Mock

import pytest

from app.ingestion import pipeline
from app.processing.ohlcv import OHLCVQualityError, normalize_ohlcv
from app.storage.iceberg_client import OHLCV_SCHEMA, IcebergStorage


def quote(**changes):
    return {
        "symbol": "AAPL",
        "datetime": "2026-12-09",
        "open": "100",
        "high": "110",
        "low": "90",
        "close": "105",
        "volume": "1000",
        **changes,
    }


@pytest.mark.parametrize(
    ("changes", "rule"),
    [
        ({"symbol": " "}, "symbol_must_be_nonblank"),
        ({"datetime": "2026-02-30"}, "datetime_must_be_iso_date"),
        ({"open": "NaN"}, "price_must_be_finite_and_positive"),
        ({"low": float("inf")}, "price_must_be_finite_and_positive"),
        ({"open": 0}, "price_must_be_finite_and_positive"),
        ({"close": None}, "price_must_be_finite_and_positive"),
        ({"close": "111"}, "open_and_close_must_be_in_low_high"),
        ({"volume": "-1"}, "volume_must_be_nonnegative_int64"),
        ({"volume": 1.5}, "volume_must_be_nonnegative_int64"),
        ({"volume": 2**63}, "volume_must_be_nonnegative_int64"),
    ],
)
def test_invalid_quote_rejects_batch(changes, rule):
    with pytest.raises(OHLCVQualityError, match=rf"row=2 .*rule={rule}"):
        normalize_ohlcv([quote(), quote(**changes)])


def test_zero_volume_is_valid_and_duplicate_rows_are_counted(caplog):
    with caplog.at_level(logging.INFO):
        frame = normalize_ohlcv([quote(volume=0), quote(volume=1)])
    assert frame["volume"].to_list() == [0, 1]
    assert "duplicate_rows=1" in caplog.text


@pytest.mark.parametrize("backend", ["parquet", "iceberg"])
def test_pipeline_rejects_invalid_batch_and_writes_next_symbol(
    monkeypatch, caplog, backend
):
    caplog.set_level(logging.INFO, logger=pipeline.__name__)
    client = Mock()
    client.get_time_series.side_effect = [
        {"values": [quote(), quote(volume=-1)]},
        {"values": [quote()]},
    ]
    monkeypatch.setattr(pipeline, "TwelveDataClient", Mock(return_value=client))

    if backend == "iceberg":
        from app.storage import iceberg_client

        catalog = Mock()
        table = catalog.load_table.return_value
        table.schema.return_value.as_arrow.return_value = OHLCV_SCHEMA
        table.upsert.return_value = Mock(rows_inserted=1, rows_updated=0)
        monkeypatch.setattr(iceberg_client, "create_catalog", lambda: catalog)
        monkeypatch.setattr(
            IcebergStorage, "get_latest_date", lambda self, symbol: None
        )
    else:
        storage = Mock()
        storage.object_exists.return_value = False
        monkeypatch.setattr(pipeline, "S3Storage", Mock(return_value=storage))

    with pytest.raises(pipeline.PipelineExecutionError, match=r"\['AAPL'\]"):
        pipeline.run_pipeline(["AAPL", "MSFT"], "1day", 100, backend=backend)

    assert "symbol=AAPL row=2 date=2026-12-09 field=volume" in caplog.text
    if backend == "iceberg":
        table.upsert.assert_called_once()
        assert table.upsert.call_args.args[0]["symbol"].to_pylist() == ["MSFT"]
    else:
        storage.upload_object.assert_called_once()
        assert (
            storage.upload_object.call_args.kwargs["key"]
            == "processed/MSFT_1day.parquet"
        )
    client.close.assert_called_once()
