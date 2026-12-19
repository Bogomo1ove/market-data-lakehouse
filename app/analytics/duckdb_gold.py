import argparse
from datetime import UTC, date, datetime, timedelta

import duckdb
import pyarrow as pa

from app.analytics.duckdb_connection import iceberg_table_name, open_lakehouse
from app.common import config
from app.ingestion.pipeline import SYMBOLS
from app.processing.trading_calendar import completed_sessions

SQL_DIR = config.BASE_DIR / "sql" / "gold"


def daily_metrics(
    connection: duckdb.DuckDBPyConnection,
    symbols: list[str],
    start: date,
    end: date,
    *,
    as_of: datetime,
) -> pa.Table:
    if start > end:
        raise ValueError("Start date must be on or before end date")
    sessions = sorted(completed_sessions(start - timedelta(days=60), end, as_of=as_of))
    history = [day for day in sessions if day < start][-19:]
    report = [day for day in sessions if day >= start]
    connection.register(
        "report_sessions",
        pa.table({"session_date": pa.array(history + report, pa.date32())}),
    )
    connection.register(
        "report_symbols",
        pa.table({"symbol": pa.array(sorted(set(symbols)), pa.string())}),
    )
    return connection.sql(
        (SQL_DIR / "daily_metrics.sql").read_text(), params=[start, end]
    ).to_arrow_table()


def period_summary(connection: duckdb.DuckDBPyConnection, daily: pa.Table) -> pa.Table:
    connection.register("report_daily_metrics", daily)
    return connection.sql((SQL_DIR / "period_summary.sql").read_text()).to_arrow_table()


def main() -> None:
    parser = argparse.ArgumentParser(description="Read-only Iceberg Gold analytics")
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--symbols", nargs="+", default=SYMBOLS)
    parser.add_argument("--table", default=config.GOLD_DAILY_RETURNS_TABLE)
    args = parser.parse_args()
    if args.start > args.end:
        parser.error("--start must be on or before --end")

    with open_lakehouse() as connection:
        connection.execute(
            "CREATE TEMP VIEW gold_returns AS SELECT * FROM "
            + iceberg_table_name(args.table)
        )
        daily = daily_metrics(
            connection, args.symbols, args.start, args.end, as_of=datetime.now(UTC)
        )
        connection.from_arrow(period_summary(connection, daily)).show(max_width=240)
        connection.from_arrow(daily).show(max_width=180)


if __name__ == "__main__":
    main()
