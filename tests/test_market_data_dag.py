import importlib.util
import os
import subprocess
import sys
from pathlib import Path

import pytest


def test_dbt_runs_only_after_gold_and_is_required_for_dag_success(tmp_path):
    if importlib.util.find_spec("airflow") is None:
        pytest.skip("Install requirements-dev.txt for DAG validation")
    path = Path(__file__).resolve().parents[1] / "dags" / "market_data_daily.py"
    # Airflow configures global logging on import; keep it outside unit-test state.
    code = """import runpy
import sys
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import patch

dag = runpy.run_path(sys.argv[1])["dag"]
assert set(dag.task_ids) == {
    "refresh_iceberg",
    "report_iceberg_completeness",
    "refresh_gold_daily_returns",
    "build_dbt_analytics",
    "check_lakehouse_health",
}
gold = dag.get_task("refresh_gold_daily_returns")
dbt = dag.get_task("build_dbt_analytics")
assert gold.upstream_task_ids == {"refresh_iceberg"}
assert dbt.upstream_task_ids == {"refresh_gold_daily_returns"}
health = dag.get_task("check_lakehouse_health")
assert dbt.downstream_task_ids == {health.task_id}
assert health.upstream_task_ids == {dbt.task_id}
assert health.trigger_rule == "all_success"
assert health.do_xcom_push is False
assert health.downstream_task_ids == set()
assert dbt.trigger_rule == "all_success"
assert dbt.skip_on_exit_code == []
assert dbt.do_xcom_push is False
assert dag.max_active_runs == 1

cutoff = datetime(2026, 12, 19, 1, tzinfo=UTC)
started = datetime(2026, 12, 22, 1, tzinfo=UTC)
run = SimpleNamespace(run_type="scheduled", run_id="scheduled_test",
                      run_after=started, start_date=started)
ctx = {"dag_run": run, "data_interval_end": cutoff}
with patch.dict(health.python_callable.__globals__, get_current_context=lambda: ctx):
    with patch("scripts.check_lakehouse_health.check_run") as check:
        health.python_callable()
        assert check.call_args.kwargs["scheduled"] is True
        assert check.call_args.kwargs["as_of"] == cutoff
        assert check.call_args.kwargs["started_at"] == started
        run.run_type = "manual"
        del ctx["data_interval_end"]
        health.python_callable()
        assert check.call_args.kwargs["scheduled"] is False
        assert check.call_args.kwargs["as_of"] != cutoff

    ctx["params"] = {"symbols": ["AAPL"], "start_date": None, "end_date": None}
    with patch("app.ingestion.pipeline.run_pipeline") as pipeline:
        window = dag.get_task("refresh_iceberg").python_callable()
        assert pipeline.call_args.kwargs["airflow_run_id"] == run.run_id
        assert window["end"] == "2026-12-21"
        assert pipeline.call_args.kwargs["end_date"].isoformat() == window["end"]
"""
    result = subprocess.run(
        [sys.executable, "-c", code, str(path)],
        env={
            **os.environ,
            "AIRFLOW_HOME": str(tmp_path / "airflow"),
            "DBT_TARGET_PATH": str(tmp_path / "target"),
        },
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
