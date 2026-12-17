import logging
from datetime import date
from math import isfinite

import polars as pl

logger = logging.getLogger(__name__)

OHLCV_KEY = ("symbol", "datetime")
PRICE_COLUMNS = ("open", "high", "low", "close")
OHLCV_DTYPES = {
    "symbol": pl.String,
    "datetime": pl.Date,
    **dict.fromkeys(PRICE_COLUMNS, pl.Float64),
    "volume": pl.Int64,
}


class OHLCVQualityError(ValueError):
    """An input batch contains an invalid quote."""


def parse_price(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise ValueError
    price = float(value)
    if not isfinite(price) or price <= 0:
        raise ValueError
    return price


def parse_volume(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise ValueError
    if isinstance(value, float) and not value.is_integer():
        raise ValueError
    volume = int(value)
    if not 0 <= volume <= 2**63 - 1:
        raise ValueError
    return volume


def normalize_ohlcv(records: list[dict]) -> pl.DataFrame:
    if not records:
        raise ValueError("Нет данных для сохранения")

    rows = []
    keys = set()
    for index, record in enumerate(records, start=1):
        if not isinstance(record, dict):
            raise OHLCVQualityError(f"row={index} rule=record_must_be_object")

        raw_day = record.get("datetime")
        trading_date = None
        if isinstance(raw_day, str):
            try:
                parsed_day = date.fromisoformat(raw_day)
                if parsed_day.isoformat() == raw_day:
                    trading_date = parsed_day
            except ValueError:
                pass

        context = f"row={index} date={trading_date or 'unknown'}"
        missing = OHLCV_DTYPES.keys() - record.keys()
        if missing:
            raise OHLCVQualityError(
                f"{context} rule=Отсутствуют обязательные колонки "
                f"fields={sorted(missing)}"
            )

        symbol = record["symbol"]
        if not isinstance(symbol, str) or not symbol.strip():
            raise OHLCVQualityError(f"{context} rule=symbol_must_be_nonblank")
        if trading_date is None:
            raise OHLCVQualityError(f"{context} rule=datetime_must_be_iso_date")

        prices = {}
        for field in PRICE_COLUMNS:
            try:
                prices[field] = parse_price(record[field])
            except (ValueError, OverflowError):
                raise OHLCVQualityError(
                    f"{context} field={field} rule=price_must_be_finite_and_positive"
                ) from None

        if prices["low"] > min(prices["open"], prices["close"]) or prices["high"] < max(
            prices["open"], prices["close"]
        ):
            raise OHLCVQualityError(
                f"{context} rule=open_and_close_must_be_in_low_high"
            )

        try:
            volume = parse_volume(record["volume"])
        except (ValueError, OverflowError):
            raise OHLCVQualityError(
                f"{context} field=volume rule=volume_must_be_nonnegative_int64"
            ) from None

        keys.add((symbol, trading_date))
        rows.append(
            {"symbol": symbol, "datetime": trading_date, **prices, "volume": volume}
        )

    duplicates = len(rows) - len(keys)
    if duplicates:
        logger.info(
            "OHLCV input duplicates: rows=%d duplicate_rows=%d", len(rows), duplicates
        )

    return pl.from_dicts(rows, schema=OHLCV_DTYPES)
