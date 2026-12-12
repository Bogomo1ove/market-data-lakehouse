from datetime import date
from uuid import uuid4

import pyarrow as pa
import pytest
from pyiceberg.catalog.rest import RestCatalog

from app.common.config import (
    S3_ACCESS_KEY,
    S3_ENDPOINT_URL,
    S3_REGION,
    S3_SECRET_KEY,
)


pytestmark = pytest.mark.integration


def test_isolated_iceberg_upsert(record_property):
    catalog = RestCatalog(
        name="seaweedfs",
        uri="http://localhost:8181",
        warehouse="s3://market-data-iceberg",
        credential=f"{S3_ACCESS_KEY}:{S3_SECRET_KEY}",
        **{
            "oauth2-server-uri": "http://localhost:8181/v1/oauth/tokens",
            "s3.endpoint": S3_ENDPOINT_URL,
            "s3.access-key-id": S3_ACCESS_KEY,
            "s3.secret-access-key": S3_SECRET_KEY,
            "s3.region": S3_REGION,
            "s3.path-style-access": "true",
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        },
    )
    schema = pa.schema([
        pa.field("symbol", pa.string(), nullable=False),
        pa.field("datetime", pa.date32(), nullable=False),
        pa.field("open", pa.float64()),
        pa.field("high", pa.float64()),
        pa.field("low", pa.float64()),
        pa.field("close", pa.float64()),
        pa.field("volume", pa.int64()),
    ])
    identifier = f"market_data.ohlcv_upsert_test_{uuid4().hex}"
    record_property("table", identifier)
    print(f"\nIsolated table: {identifier}", flush=True)
    catalog.create_namespace_if_not_exists("market_data")
    table = catalog.create_table(identifier, schema=schema)
    schema = table.schema().as_arrow()
    assert table.current_snapshot() is None

    def row(symbol, day, close):
        return {
            "symbol": symbol,
            "datetime": date(2026, 12, day),
            "open": 100.0,
            "high": 110.0,
            "low": 90.0,
            "close": close,
            "volume": 1000,
        }

    def read_rows():
        current = catalog.load_table(identifier)
        rows = current.scan().to_arrow().to_pylist()
        keys = [(r["symbol"], r["datetime"]) for r in rows]
        assert len(keys) == len(set(keys))
        return current, sorted(rows, key=lambda r: (r["symbol"], r["datetime"]))

    first = row("AAPL", 9, 101.0)
    second = row("MSFT", 9, 102.0)
    initial = pa.Table.from_pylist([first, second], schema=schema)
    result = table.upsert(initial, join_cols=["symbol", "datetime"])
    assert (result.rows_inserted, result.rows_updated) == (2, 0)
    table, rows = read_rows()
    assert rows == [first, second]
    assert len(table.metadata.snapshots) == 1
    initial_snapshot = table.current_snapshot().snapshot_id

    updated = row("AAPL", 9, 105.0)
    added = row("AAPL", 10, 106.0)
    changes = pa.Table.from_pylist([updated, added], schema=schema)
    result = table.upsert(changes, join_cols=["symbol", "datetime"])
    assert (result.rows_inserted, result.rows_updated) == (1, 1)
    table, rows = read_rows()
    expected = [updated, added, second]
    assert rows == expected
    assert table.current_snapshot().snapshot_id != initial_snapshot
    snapshots = [s.snapshot_id for s in table.metadata.snapshots]
    assert initial_snapshot in snapshots
    historical_rows = table.scan(snapshot_id=initial_snapshot).to_arrow().to_pylist()
    assert sorted(historical_rows, key=lambda r: r["symbol"]) == [first, second]
    print(f"Snapshots after insert/update: {len(snapshots)}", flush=True)

    result = table.upsert(changes, join_cols=["symbol", "datetime"])
    assert (result.rows_inserted, result.rows_updated) == (0, 0)
    table, rows = read_rows()
    assert rows == expected
    assert [s.snapshot_id for s in table.metadata.snapshots] == snapshots
    print("Repeated upsert: unchanged data and snapshots", flush=True)

    empty = pa.Table.from_pylist([], schema=schema)
    result = table.upsert(empty, join_cols=["symbol", "datetime"])
    assert (result.rows_inserted, result.rows_updated) == (0, 0)
    table, rows = read_rows()
    assert rows == expected
    assert [s.snapshot_id for s in table.metadata.snapshots] == snapshots
    # Keep the isolated table for inspection; never drop existing data here.
