import logging
from unittest.mock import Mock
from uuid import uuid4

import pytest

from app.ingestion import pipeline
from app.storage.iceberg_client import IcebergStorage
from scripts.replay_bronze import replay_bronze


@pytest.mark.integration
def test_archived_response_recreates_iceberg_rows(monkeypatch, caplog):
    suffix = uuid4().hex
    live = IcebergStorage(f"market_data.bronze_ingest_test_{suffix}")
    target = IcebergStorage(f"market_data.bronze_replay_test_{suffix}")
    live.create_table()
    target.create_table()

    client = Mock()
    client.get_time_series.return_value = {
        "meta": {"symbol": "AAPL"},
        "values": [
            {
                "datetime": "2026-12-09",
                "open": "100",
                "high": "110",
                "low": "90",
                "close": "105",
                "volume": "1000",
            }
        ],
    }
    monkeypatch.setattr(pipeline, "TwelveDataClient", lambda **_: client)
    with caplog.at_level(logging.INFO, logger="app.storage.bronze"):
        pipeline.run_pipeline(
            ["AAPL"],
            "1day",
            100,
            backend="iceberg",
            iceberg_table=live.identifier,
            archive_bronze=True,
        )
    [key] = [
        record.args[0]
        for record in caplog.records
        if record.msg == "Bronze response archived: key=%s"
    ]

    first = replay_bronze(key, target.identifier)
    snapshot = target.load_table().current_snapshot().snapshot_id
    repeated = replay_bronze(key, target.identifier)
    assert (first.rows_inserted, first.rows_updated) == (1, 0)
    assert (repeated.rows_inserted, repeated.rows_updated) == (0, 0)
    assert target.load_table().current_snapshot().snapshot_id == snapshot
    assert (
        target.load_table()
        .scan()
        .to_arrow()
        .equals(live.load_table().scan().to_arrow())
    )
    client.get_time_series.assert_called_once()
