import pyarrow as pa
import pytest

from app.common.config import GOLD_DAILY_RETURNS_TABLE
from app.storage.iceberg_client import create_catalog


@pytest.mark.integration
def test_duckdb_reads_the_same_gold_snapshot_as_pyiceberg():
    pytest.importorskip("duckdb")
    from app.analytics.duckdb_gold import iceberg_table_name, open_lakehouse

    table = create_catalog().load_table(GOLD_DAILY_RETURNS_TABLE)
    snapshot = table.current_snapshot()
    assert snapshot is not None
    source = table.scan(snapshot_id=snapshot.snapshot_id).to_arrow()
    expected = source.sort_by([("symbol", "ascending"), ("datetime", "ascending")])
    assert expected.num_rows > 0
    identifier = iceberg_table_name(GOLD_DAILY_RETURNS_TABLE)
    with open_lakehouse() as connection:
        actual = connection.sql(
            f"SELECT * FROM {identifier} AT (VERSION => {snapshot.snapshot_id}) "
            "ORDER BY symbol, datetime"
        ).to_arrow_table()
        assert connection.execute(
            "SELECT readonly FROM duckdb_databases() WHERE database_name = 'lakehouse'"
        ).fetchone() == (True,)

    assert expected.column_names == actual.column_names
    for want, got in zip(expected.schema, actual.schema, strict=True):
        if pa.types.is_large_string(want.type):
            assert pa.types.is_string(got.type) or pa.types.is_large_string(got.type)
        else:
            assert want.type == got.type
    assert expected.to_pylist() == actual.to_pylist()
