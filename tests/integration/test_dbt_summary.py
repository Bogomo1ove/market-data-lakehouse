import os
import subprocess
from collections import defaultdict
from statistics import mean, stdev

import pytest

from app.common import config
from app.storage.iceberg_client import create_catalog


@pytest.mark.integration
def test_dbt_summary_matches_gold_and_preserves_source_snapshot(tmp_path):
    duckdb = pytest.importorskip("duckdb")
    executable = config.BASE_DIR / ".venv" / "dbt" / "bin" / "python"
    if not executable.exists():
        pytest.skip("Install requirements-dbt.txt in .venv/dbt first")

    table = create_catalog().load_table(config.GOLD_DAILY_RETURNS_TABLE)
    snapshot = table.current_snapshot()
    assert snapshot is not None
    grouped = defaultdict(list)
    for row in table.scan(snapshot_id=snapshot.snapshot_id).to_arrow().to_pylist():
        grouped[row["symbol"]].append(row)
    assert grouped
    database_path = tmp_path / "analytics.duckdb"

    result = subprocess.run(
        [str(executable), "-m", "scripts.run_dbt", "build"],
        cwd=config.BASE_DIR,
        env={
            **os.environ,
            "DBT_DATABASE_PATH": str(database_path),
            "DBT_TARGET_PATH": str(tmp_path / "target"),
            "DBT_LOG_PATH": str(tmp_path / "logs"),
        },
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr

    with duckdb.connect(str(database_path), read_only=True) as connection:
        actual = (
            connection.sql(
                "SELECT * FROM analytics.analytics.symbol_return_summary "
                "ORDER BY symbol"
            )
            .to_arrow_table()
            .to_pylist()
        )

    assert len(actual) == len(grouped)
    for row in actual:
        quotes = sorted(grouped[row["symbol"]], key=lambda item: item["datetime"])
        returns = [
            item["daily_return"] for item in quotes if item["daily_return"] is not None
        ]
        assert row["first_session"] == quotes[0]["datetime"]
        assert row["last_session"] == quotes[-1]["datetime"]
        assert row["last_close"] == quotes[-1]["close"]
        assert row["quote_count"] == len(quotes)
        assert row["return_count"] == len(returns)
        assert row["missing_return_count"] == len(quotes) - len(returns)
        if returns:
            assert row["mean_daily_return"] == pytest.approx(mean(returns))
            assert row["min_daily_return"] == min(returns)
            assert row["max_daily_return"] == max(returns)
        else:
            assert row["mean_daily_return"] is None
            assert row["min_daily_return"] is None
            assert row["max_daily_return"] is None
        if len(returns) >= 2:
            assert row["sample_daily_volatility"] == pytest.approx(stdev(returns))
        else:
            assert row["sample_daily_volatility"] is None

    table.refresh()
    assert table.current_snapshot().snapshot_id == snapshot.snapshot_id
