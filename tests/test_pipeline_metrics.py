import json
import logging
from datetime import UTC, date, datetime
from unittest.mock import Mock

import pytest
import requests

from app.common.logger import JsonFormatter
from app.ingestion import pipeline


def events(caplog):
    return [
        json.loads(JsonFormatter().format(record))
        for record in caplog.records
        if record.name == "app.ingestion.metrics"
    ]


def test_partial_failure_counts_rejected_batch_and_preserves_context(
    monkeypatch, caplog
):
    caplog.set_level(logging.INFO)
    client = Mock()
    monkeypatch.setattr(pipeline, "TwelveDataClient", lambda **_: client)
    storage = Mock()
    monkeypatch.setattr(pipeline, "IcebergStorage", lambda _: storage)
    row = {"datetime": "2026-12-09"}
    client.get_time_series.side_effect = [
        {"values": [row, row]},
        requests.Timeout("secret-value"),
        {"values": [{"datetime": "2026-12-10"}]},
    ]
    storage.upsert.return_value = Mock(rows_inserted=0, rows_updated=1)
    with pytest.raises(pipeline.PipelineExecutionError):
        pipeline.run_pipeline(
            ["AAPL", "MSFT", "NVDA"],
            "1day",
            100,
            start_date=date(2026, 12, 9),
            end_date=date(2026, 12, 9),
            backend="iceberg",
            airflow_run_id="manual-test",
        )
    records = events(caplog)
    assert [r["event"] for r in records] == [
        "pipeline_started",
        "symbol_finished",
        "symbol_finished",
        "symbol_finished",
        "pipeline_finished",
    ]
    assert len({r["run_id"] for r in records}) == 1
    assert all(r["airflow_run_id"] == "manual-test" for r in records)
    assert all(datetime.fromisoformat(r["timestamp"]).tzinfo == UTC for r in records)
    assert all(r["duration_ms"] >= 0 for r in records[1:])
    assert all(r["mode"] == "backfill" for r in records[1:-1])
    assert records[2]["error_type"] == "Timeout"
    assert records[3]["error_type"] == "OHLCVQualityError"
    assert "secret-value" not in caplog.text
    summary = records[-1]
    assert summary["status"] == "partial_failure"
    assert summary["symbols_succeeded"] == 1
    assert summary["symbols_failed"] == 2
    assert summary["symbols_unprocessed"] == 0
    assert summary["quality_rejections"] == 1
    assert summary["rows_received"] == 3
    assert summary["rows_processed"] == 2
    assert summary["rows_inserted"] == 0
    assert summary["rows_updated"] == 1


def test_client_failure_emits_failed_run_without_exposing_exception(
    monkeypatch, caplog
):
    caplog.set_level(logging.INFO)
    monkeypatch.setattr(
        pipeline, "TwelveDataClient", Mock(side_effect=ValueError("secret"))
    )
    with pytest.raises(ValueError, match="secret"):
        pipeline.run_pipeline(["AAPL"], "1day", 100)
    start, summary = events(caplog)
    assert start["run_id"] == summary["run_id"]
    assert summary["status"] == "failed"
    assert summary["fatal_error_type"] == "ValueError"
    assert summary["symbols_unprocessed"] == 1
    assert summary["symbols_failed"] == 0
    assert "secret" not in caplog.text


def test_empty_parquet_batch_has_no_upsert_counts(monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    client = Mock()
    client.get_time_series.return_value = {"values": []}
    storage = Mock()
    storage.object_exists.return_value = False
    monkeypatch.setattr(pipeline, "TwelveDataClient", lambda **_: client)
    monkeypatch.setattr(pipeline, "S3Storage", lambda: storage)
    pipeline.run_pipeline(["AAPL"], "1day", 100)
    _, batch, summary = events(caplog)
    assert batch["mode"] == "initial"
    assert summary["status"] == "success"
    assert summary["rows_processed"] == 0
    assert summary["rows_inserted"] is None
    assert summary["rows_updated"] is None
    storage.upload_object.assert_not_called()
