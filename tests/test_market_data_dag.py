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

dag = runpy.run_path(sys.argv[1])["dag"]
assert set(dag.task_ids) == {
    "refresh_iceberg",
    "report_iceberg_completeness",
    "refresh_gold_daily_returns",
    "build_dbt_analytics",
}
gold = dag.get_task("refresh_gold_daily_returns")
dbt = dag.get_task("build_dbt_analytics")
assert gold.upstream_task_ids == {"refresh_iceberg"}
assert dbt.upstream_task_ids == {"refresh_gold_daily_returns"}
assert dbt.downstream_task_ids == set()
assert dbt.trigger_rule == "all_success"
assert dbt.skip_on_exit_code == []
assert dbt.do_xcom_push is False
assert dag.max_active_runs == 1
"""
    result = subprocess.run(
        [sys.executable, "-c", code, str(path)],
        env={**os.environ, "AIRFLOW_HOME": str(tmp_path / "airflow")},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
