import argparse
import logging
from datetime import UTC, date, datetime, timedelta

import polars as pl
import pyarrow as pa

from app.common.config import GOLD_DAILY_RETURNS_TABLE, ICEBERG_TABLE
from app.common.logger import setup_logging
from app.processing.ohlcv import OHLCV_KEY
from app.processing.trading_calendar import completed_sessions
from app.storage.iceberg_client import create_catalog

logger = logging.getLogger(__name__)

DAILY_RETURNS_SCHEMA = pa.schema(
    [
        pa.field("symbol", pa.large_string(), nullable=False),
        pa.field("datetime", pa.date32(), nullable=False),
        pa.field("close", pa.float64(), nullable=False),
        pa.field("previous_session", pa.date32()),
        pa.field("previous_close", pa.float64()),
        pa.field("daily_return", pa.float64()),
    ]
)


def calculate_daily_returns(quotes: pl.DataFrame, *, as_of: datetime) -> pl.DataFrame:
    dates = quotes["datetime"]
    first, last = dates.min(), dates.max()
    if not isinstance(first, date) or not isinstance(last, date):
        raise ValueError("Silver has no dated quotes to publish")
    if quotes.select(pl.struct(OHLCV_KEY).is_duplicated().any()).item():
        raise ValueError("Silver contains duplicate (symbol, datetime) keys")

    # Include earlier sessions so the first quote can show its expected predecessor.
    sessions = sorted(completed_sessions(first - timedelta(days=14), last, as_of=as_of))
    calendar = pl.DataFrame({"datetime": sessions}, schema={"datetime": pl.Date})
    calendar = calendar.with_columns(
        pl.col("datetime").shift(1).alias("previous_session")
    )
    current = quotes.join(calendar, on="datetime", how="inner", validate="m:1")
    if current.is_empty():
        raise ValueError("Silver has no quotes for completed trading sessions")
    valid_prices = (pl.col("close").is_finite() & (pl.col("close") > 0)).fill_null(
        False
    )
    if not current.select(valid_prices.all()).item():
        raise ValueError("Silver contains missing or invalid closing prices")

    previous = current.select(
        "symbol",
        pl.col("datetime").alias("previous_session"),
        pl.col("close").alias("previous_close"),
    )
    return (
        current.join(
            previous, on=["symbol", "previous_session"], how="left", validate="m:1"
        )
        .with_columns(
            (pl.col("close") / pl.col("previous_close") - 1).alias("daily_return")
        )
        .select(DAILY_RETURNS_SCHEMA.names)
        .sort(OHLCV_KEY)
    )


def refresh_daily_returns(
    *,
    source_identifier: str = ICEBERG_TABLE,
    target_identifier: str = GOLD_DAILY_RETURNS_TABLE,
) -> int:
    if source_identifier == target_identifier:
        raise ValueError("Gold requires a separate Iceberg table")
    namespace, _ = target_identifier.rsplit(".", 1)
    catalog = create_catalog()
    source = catalog.load_table(source_identifier)
    snapshot = source.current_snapshot()
    if snapshot is None:
        raise ValueError("Silver has no snapshot to publish")
    quotes = pl.from_arrow(
        source.scan(
            selected_fields=("symbol", "datetime", "close"),
            snapshot_id=snapshot.snapshot_id,
        ).to_arrow()
    )
    returns = calculate_daily_returns(quotes, as_of=datetime.now(UTC))

    catalog.create_namespace_if_not_exists(namespace)
    target = catalog.create_table_if_not_exists(
        target_identifier, schema=DAILY_RETURNS_SCHEMA
    )
    if not target.schema().as_arrow().equals(DAILY_RETURNS_SCHEMA):
        raise ValueError("Destination table has an incompatible Gold schema")
    existing = pl.from_arrow(target.scan().to_arrow()).sort(OHLCV_KEY)
    if returns.equals(existing):
        logger.info(
            "Gold daily returns unchanged: table=%s rows=%d",
            target_identifier,
            returns.height,
        )
    else:
        publish = target.append if existing.is_empty() else target.overwrite
        publish(
            returns.to_arrow().cast(DAILY_RETURNS_SCHEMA),
            snapshot_properties={
                "source_table": source_identifier,
                "source_snapshot_id": str(snapshot.snapshot_id),
            },
        )
        logger.info(
            "Gold daily returns published: table=%s rows=%d",
            target_identifier,
            returns.height,
        )
    return returns.height


def main() -> None:
    parser = argparse.ArgumentParser(description="Refresh daily returns in Iceberg")
    parser.add_argument("--source", default=ICEBERG_TABLE)
    parser.add_argument("--target", default=GOLD_DAILY_RETURNS_TABLE)
    args = parser.parse_args()
    setup_logging()
    refresh_daily_returns(source_identifier=args.source, target_identifier=args.target)


if __name__ == "__main__":
    main()
