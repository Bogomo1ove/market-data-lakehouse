from datetime import date
from uuid import uuid4

import pyarrow as pa
import pytest

from app.storage.iceberg_client import OHLCV_SCHEMA, create_catalog


pytestmark = pytest.mark.integration


def test_isolated_iceberg_upsert(record_property):
    catalog = create_catalog()
    identifier = f"market_data.ohlcv_upsert_test_{uuid4().hex}"
    record_property("table", identifier)
    print(f"\nIsolated table: {identifier}", flush=True)
    catalog.create_namespace_if_not_exists("market_data")
    table = catalog.create_table(identifier, schema=OHLCV_SCHEMA)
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
