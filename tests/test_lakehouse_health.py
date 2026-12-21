import json
import sys
from datetime import UTC, date, datetime
from unittest.mock import Mock

import pyarrow as pa
import pytest
from pyiceberg.table.snapshots import Summary

from app.common import config
from scripts import check_lakehouse_health as health


@pytest.mark.parametrize(
    ("as_of", "expected", "lag"),
    [
        ("2026-11-26T22:00:00Z", "2026-11-25", 0),  # Thanksgiving
        ("2026-11-27T17:59:59Z", "2026-11-25", 0),
        ("2026-11-27T18:00:00Z", "2026-11-27", 1),  # early close
        ("2026-11-29T22:00:00Z", "2026-11-27", 1),
        ("2026-11-30T21:00:00Z", "2026-11-30", 2),
    ],
)
def test_lag_uses_only_completed_sessions(as_of, expected, lag):
    layer = {
        "AAPL": {date(2026, 11, 25), date(2026, 11, 26), date(2026, 12, 1)},
        "NVDA": set(),
    }
    report = health.freshness({"silver": layer}, datetime.fromisoformat(as_of))
    assert report["expected_session"] == expected
    assert report["layers"]["silver"]["AAPL"] == {
        "last_session": "2026-11-25",
        "lag_sessions": lag,
    }
    assert report["layers"]["silver"]["NVDA"] == {
        "last_session": None,
        "lag_sessions": None,
    }


@pytest.mark.parametrize(
    ("statuses", "expected"),
    [
        (["pass", "success"], "success"),
        (["pass", "warn"], "warning"),
        (["fail", "skipped"], "failed"),
        (["error"], "failed"),
        (["skipped"], "incomplete"),
        ([], "empty"),
    ],
)
def test_dbt_build(tmp_path, statuses, expected):
    path = tmp_path / "run_results.json"
    artifact = {
        "args": {"which": "build"},
        "metadata": {"generated_at": "2026-12-18T22:00:00Z"},
        "results": [{"status": status} for status in statuses],
    }
    path.write_text(json.dumps(artifact))
    assert health.dbt_build(path) == {
        "status": expected,
        "generated_at": "2026-12-18T22:00:00+00:00",
    }


def test_unknown_dbt_state(tmp_path):
    path = tmp_path / "run_results.json"
    assert health.dbt_build(path)["status"] == "missing"
    path.write_text("{")
    assert health.dbt_build(path)["status"] == "invalid"
    path.write_text('{"args":{"which":"test"}}')
    assert health.dbt_build(path)["status"] == "not_build"


def test_lineage_requires_both_table_and_snapshot():
    silver = Mock(snapshot_id=42)
    gold = Mock(snapshot_id=55, summary=None)
    assert health.lineage(silver, gold)["matches_current_silver"] is None
    for table, snapshot, expected in [
        (config.ICEBERG_TABLE, "42", True),
        (config.ICEBERG_TABLE, "41", False),
        ("another.table", "42", False),
    ]:
        gold.summary = Summary(
            operation="append", source_table=table, source_snapshot_id=snapshot
        )
        assert health.lineage(silver, gold)["matches_current_silver"] is expected


def test_report_reads_pinned_snapshots_and_handles_empty_gold(monkeypatch, tmp_path):
    catalog = Mock()
    monkeypatch.setattr(health, "create_catalog", lambda: catalog)
    silver, gold = Mock(), Mock()
    catalog.load_table.side_effect = [silver, gold]
    silver.current_snapshot.return_value = Mock(snapshot_id=42)
    gold.current_snapshot.return_value = None
    data = pa.table({"symbol": ["AAPL"], "datetime": [date(2026, 12, 18)]})
    silver.scan.return_value.to_arrow_batch_reader.return_value = data.to_reader()
    report = health.build_report(
        tmp_path / "missing", as_of=datetime(2026, 12, 20, tzinfo=UTC)
    )
    silver.scan.assert_called_once_with(
        snapshot_id=42, selected_fields=("symbol", "datetime")
    )
    gold.scan.assert_not_called()
    assert report["layers"]["silver"]["AAPL"]["lag_sessions"] == 0
    assert report["layers"]["gold"]["AAPL"]["lag_sessions"] is None


def test_cli_writes_json(monkeypatch, tmp_path, capsys):
    output = tmp_path / "data" / "health.json"
    monkeypatch.setenv("DBT_TARGET_PATH", str(tmp_path))
    monkeypatch.setattr(sys, "argv", ["health", "--output", str(output)])
    report = {
        "as_of": "2026-12-20T00:00:00Z",
        "expected_session": "2026-12-18",
        "layers": {},
        "lineage": {"matches_current_silver": None},
        "dbt": {"status": "missing"},
    }
    build = Mock(return_value=report)
    monkeypatch.setattr(health, "build_report", build)
    health.main()
    assert build.call_args.args == (tmp_path / "run_results.json",)
    assert json.loads(output.read_text()) == report
    assert "dbt build: missing" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("scheduled", "lag", "dbt_status", "expected_error"),
    [
        (True, 0, "success", None),
        (True, 1, "success", "gold/AAPL"),
        (True, None, "success", "gold/AAPL"),
        (False, 1, "success", None),
        (False, 0, "missing", "dbt build: missing"),
        (True, 0, "warning", None),
        (True, 0, "failed", "dbt build: failed"),
        (False, 0, "stale", "predate"),
    ],
)
def test_airflow_health_policy(
    monkeypatch, tmp_path, scheduled, lag, dbt_status, expected_error
):
    as_of = datetime(2026, 12, 19, 1, tzinfo=UTC)
    report = {
        "as_of": as_of.isoformat(),
        "expected_session": "2026-12-18",
        "layers": {
            "gold": {
                "AAPL": {
                    "last_session": {0: "2026-12-18", 1: "2026-12-17", None: None}[lag],
                    "lag_sessions": lag,
                }
            }
        },
        "lineage": {"matches_current_silver": False},
        "dbt": {
            "status": "success" if dbt_status == "stale" else dbt_status,
            "generated_at": (
                "2026-12-18T01:00:00Z"
                if dbt_status == "stale"
                else "2026-12-19T01:05:00Z"
            ),
        },
    }
    monkeypatch.setattr(health, "build_report", Mock(return_value=report))
    output = tmp_path / "health" / "latest.json"

    def check():
        health.check_run(
            dbt_path=tmp_path / "run_results.json",
            output=output,
            run_id="test-run",
            started_at=as_of,
            as_of=as_of,
            scheduled=scheduled,
        )

    if expected_error:
        with pytest.raises(ValueError, match=expected_error):
            check()
    else:
        check()
    saved = json.loads(output.read_text())["airflow"]
    assert saved["run_id"] == "test-run"
    assert bool(saved["errors"]) == bool(expected_error)
    assert any("Gold source" in warning for warning in saved["warnings"])
    if not scheduled and lag:
        assert any("gold/AAPL" in warning for warning in saved["warnings"])
