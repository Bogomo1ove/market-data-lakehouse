import os
import sys
from pathlib import Path

from app.common import config


def main() -> None:
    from dbt.cli.main import dbtRunner

    project = config.BASE_DIR / "dbt"
    database_path = (
        Path(
            os.environ.get(
                "DBT_DATABASE_PATH", str(config.BASE_DIR / "data" / "analytics.duckdb")
            )
        )
        .expanduser()
        .resolve()
    )
    database_path.parent.mkdir(parents=True, exist_ok=True)
    os.environ["DBT_DATABASE_PATH"] = str(database_path)
    parts = config.GOLD_DAILY_RETURNS_TABLE.split(".")
    if len(parts) != 2 or not all(parts):
        raise ValueError("Configure GOLD_DAILY_RETURNS_TABLE as namespace.table")
    os.environ["LAKEHOUSE_PROJECT_ROOT"] = str(config.BASE_DIR)
    os.environ["DBT_GOLD_SCHEMA"], os.environ["DBT_GOLD_TABLE"] = parts
    os.environ.setdefault(
        "DBT_EXTENSION_DIR", str(config.BASE_DIR / ".venv" / "duckdb-extensions")
    )
    os.environ["DBT_SEND_ANONYMOUS_USAGE_STATS"] = "false"
    args = sys.argv[1:] or ["build"]
    result = dbtRunner().invoke(
        args + ["--project-dir", str(project), "--profiles-dir", str(project)]
    )
    if not result.success:
        if result.exception:
            raise RuntimeError("dbt failed; see its diagnostic output") from None
        raise SystemExit(1)


if __name__ == "__main__":
    main()
