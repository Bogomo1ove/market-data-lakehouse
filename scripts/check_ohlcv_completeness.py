import argparse
from collections.abc import Callable
from datetime import UTC, date, datetime

import polars as pl

from app.ingestion.pipeline import SYMBOLS
from app.processing.trading_calendar import completed_sessions
from app.storage.iceberg_client import IcebergStorage
from app.storage.s3_client import S3Storage


def parquet_trading_dates(
    storage: S3Storage, symbol: str, start: date, end: date
) -> set[date]:
    key = f"processed/{symbol}_1day.parquet"
    if not storage.object_exists(key):
        return set()
    dates = (
        pl.scan_parquet(storage.download_object(key))
        .filter(
            (pl.col("symbol") == symbol) & pl.col("datetime").is_between(start, end)
        )
        .select("datetime")
        .collect()
    )
    return set(dates["datetime"].to_list())


def report_completeness(
    symbols: list[str],
    start: date,
    end: date,
    read_dates: Callable[[str, date, date], set[date]],
    *,
    calendar_name: str = "XNAS",
) -> None:
    expected = completed_sessions(
        start, end, as_of=datetime.now(UTC), calendar_name=calendar_name
    )
    if not expected:
        print("No completed sessions in the requested date range.")
        return

    for symbol in symbols:
        stored = read_dates(symbol, start, end)
        missing = expected - stored
        print(
            f"{symbol} expected={len(expected)} present={len(expected) - len(missing)} "
            f"missing={len(missing)}"
        )
        if missing:
            print("  " + ", ".join(day.isoformat() for day in sorted(missing)))


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Report missing completed OHLCV sessions"
    )
    parser.add_argument("--backend", choices=("iceberg", "parquet"), required=True)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--symbols", nargs="+", default=SYMBOLS)
    parser.add_argument("--calendar", default="XNAS")
    args = parser.parse_args()

    if args.start > args.end:
        parser.error("--start must be on or before --end")

    if args.backend == "iceberg":
        read_dates = IcebergStorage().get_trading_dates
    else:
        storage = S3Storage()
        storage.check_connection()

        def read_dates(symbol, start, end):
            return parquet_trading_dates(storage, symbol, start, end)

    report_completeness(
        args.symbols, args.start, args.end, read_dates, calendar_name=args.calendar
    )


if __name__ == "__main__":
    main()
