import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock

import pytest

from scripts import run_dbt


@pytest.mark.parametrize("failure", [None, "test", "exception"])
def test_runner_preserves_exit_status_and_uses_configured_storage(
    failure, monkeypatch, tmp_path
):
    invoke = Mock(
        return_value=SimpleNamespace(
            success=failure is None,
            exception=RuntimeError("dbt internal error")
            if failure == "exception"
            else None,
        )
    )
    module = ModuleType("dbt.cli.main")
    module.dbtRunner = lambda: SimpleNamespace(invoke=invoke)
    monkeypatch.setitem(sys.modules, "dbt.cli.main", module)
    database_path = tmp_path / "state" / "dbt" / "analytics.duckdb"
    monkeypatch.setenv("DBT_DATABASE_PATH", str(database_path))
    monkeypatch.setattr(sys, "argv", ["run_dbt", "build"])

    if failure == "test":
        with pytest.raises(SystemExit) as exc:
            run_dbt.main()
        assert exc.value.code == 1
    elif failure == "exception":
        with pytest.raises(RuntimeError, match="dbt failed"):
            run_dbt.main()
    else:
        run_dbt.main()

    assert database_path.parent.is_dir()
    assert invoke.call_args.args[0][0] == "build"
    assert invoke.call_args.args[0][-4:] == [
        "--project-dir",
        str(run_dbt.config.BASE_DIR / "dbt"),
        "--profiles-dir",
        str(run_dbt.config.BASE_DIR / "dbt"),
    ]
