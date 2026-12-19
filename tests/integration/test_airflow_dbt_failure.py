import importlib.util
import os
import subprocess
import sys
from uuid import uuid4

import pytest

from app.common import config


@pytest.mark.integration
def test_dbt_source_failure_reaches_airflow_task(tmp_path):
    if importlib.util.find_spec("airflow") is None:
        pytest.skip("Install requirements-dev.txt for Airflow validation")
    executable = config.BASE_DIR / ".venv" / "dbt" / "bin" / "python"
    if not executable.exists():
        pytest.skip("Install requirements-dbt.txt in .venv/dbt first")
    missing_table = f"missing_dbt_source_{uuid4().hex}"
    code = """import runpy
import shlex
import sys
from pathlib import Path
from airflow.exceptions import AirflowException

dag = runpy.run_path('dags/market_data_daily.py')['dag']
task = dag.get_task('build_dbt_analytics')
task.bash_command = 'exec ' + shlex.quote(sys.argv[1]) + ' -m scripts.run_dbt build'
task.cwd = str(Path.cwd())
try:
    task.execute(context={})
except AirflowException as exc:
    assert 'non-zero exit code' in str(exc), str(exc)
    print('Expected dbt failure reached Airflow')
else:
    raise AssertionError('The Airflow task accepted a failed dbt build')
"""
    result = subprocess.run(
        [sys.executable, "-c", code, str(executable)],
        cwd=config.BASE_DIR,
        env={
            **os.environ,
            "AIRFLOW_HOME": str(tmp_path / "airflow"),
            "GOLD_DAILY_RETURNS_TABLE": f"market_gold.{missing_table}",
            "DBT_DATABASE_PATH": str(tmp_path / "analytics.duckdb"),
            "DBT_TARGET_PATH": str(tmp_path / "target"),
            "DBT_LOG_PATH": str(tmp_path / "logs"),
        },
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Expected dbt failure reached Airflow" in result.stdout
    assert missing_table in result.stdout
    assert "does not exist" in result.stdout
