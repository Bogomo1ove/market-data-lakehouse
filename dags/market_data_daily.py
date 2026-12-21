from datetime import date, timedelta
from zoneinfo import ZoneInfo

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

with DAG(
    dag_id="market_data_daily",
    description="Refresh Iceberg Gold and build tested dbt analytics",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/New_York"),
    schedule="0 20 * * 1-5",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["market-data", "iceberg"],
    params={
        "start_date": Param(None, type=["null", "string"], format="date"),
        "end_date": Param(None, type=["null", "string"], format="date"),
        "symbols": Param(
            None,
            type=["null", "array"],
            items={"type": "string", "minLength": 1},
            minItems=1,
            uniqueItems=True,
            description="Defaults to all configured symbols.",
        ),
    },
) as dag:

    @task(
        retries=2,
        retry_delay=timedelta(minutes=15),
        execution_timeout=timedelta(minutes=10),
        multiple_outputs=False,
    )
    def refresh_iceberg() -> dict:
        from app.common.logger import setup_logging
        from app.ingestion.pipeline import (
            INTERVAL,
            OUTPUTSIZE,
            OVERLAP_DAYS,
            SYMBOLS,
            run_pipeline,
        )

        context = get_current_context()
        params = context["params"]
        symbols = params["symbols"] if params["symbols"] is not None else SYMBOLS
        if set(symbols) - set(SYMBOLS):
            raise AirflowFailException(f"Supported symbols: {', '.join(SYMBOLS)}")

        start = params["start_date"]
        end = params["end_date"]
        if (start is None) != (end is None):
            raise AirflowFailException(
                "Provide both start_date and end_date for a backfill"
            )

        setup_logging()
        try:
            if start is not None:
                start_date = date.fromisoformat(start)
                end_date = date.fromisoformat(end)
                report_start = start_date
            else:
                start_date = None
                run_at = (
                    context.get("data_interval_end") or context["dag_run"].run_after
                )
                end_date = run_at.astimezone(ZoneInfo("America/New_York")).date()
                report_start = end_date - timedelta(days=OVERLAP_DAYS - 1)
            run_pipeline(
                symbols,
                INTERVAL,
                OUTPUTSIZE,
                start_date=start_date,
                end_date=end_date,
                backend="iceberg",
                archive_bronze=True,
                airflow_run_id=context["dag_run"].run_id,
            )
        except ValueError as exc:
            raise AirflowFailException(str(exc)) from None

        return {
            "symbols": symbols,
            "start": report_start.isoformat(),
            "end": end_date.isoformat(),
        }

    @task(execution_timeout=timedelta(minutes=3))
    def report_iceberg_completeness(window: dict) -> None:
        from app.storage.iceberg_client import IcebergStorage
        from scripts.check_ohlcv_completeness import report_completeness

        report_completeness(
            window["symbols"],
            date.fromisoformat(window["start"]),
            date.fromisoformat(window["end"]),
            IcebergStorage().get_trading_dates,
        )

    @task(execution_timeout=timedelta(minutes=5))
    def refresh_gold_daily_returns() -> None:
        from app.analytics.daily_returns import refresh_daily_returns

        refresh_daily_returns()

    @task(execution_timeout=timedelta(minutes=3), do_xcom_push=False)
    def check_lakehouse_health() -> None:
        import os
        from datetime import UTC, datetime
        from pathlib import Path

        from scripts.check_lakehouse_health import check_run

        context = get_current_context()
        run = context["dag_run"]
        scheduled = run.run_type == "scheduled"
        # Delayed scheduled runs must use the same cutoff as ingestion.
        cutoff = context.get("data_interval_end") or run.run_after
        check_run(
            dbt_path=Path(os.environ["DBT_TARGET_PATH"]) / "run_results.json",
            output=Path(os.environ["AIRFLOW_HOME"]) / "health" / "latest.json",
            run_id=run.run_id,
            started_at=run.start_date or run.run_after,
            as_of=cutoff if scheduled else datetime.now(UTC),
            scheduled=scheduled,
        )

    refreshed = refresh_iceberg()
    report_iceberg_completeness(refreshed)
    gold_refreshed = refresh_gold_daily_returns()
    dbt_analytics = BashOperator(
        task_id="build_dbt_analytics",
        bash_command=("exec /opt/airflow/dbt-venv/bin/python -m scripts.run_dbt build"),
        cwd="/opt/airflow/project",
        execution_timeout=timedelta(minutes=10),
        retries=1,
        retry_delay=timedelta(minutes=5),
        skip_on_exit_code=None,
        do_xcom_push=False,
    )
    refreshed >> gold_refreshed >> dbt_analytics >> check_lakehouse_health()
