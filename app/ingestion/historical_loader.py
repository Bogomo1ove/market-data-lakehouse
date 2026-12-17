from collections.abc import Callable
from datetime import date, datetime

from app.ingestion.client import TwelveDataClient, time_series_params
from app.processing.ohlcv import OHLCVQualityError


def load_historical_data(
    client: TwelveDataClient,
    symbol: str,
    interval: str = "1day",
    outputsize: int = 100,
    start_date: str | None = None,
    end_date: str | None = None,
    *,
    archive_response: Callable[[dict[str, str | int], dict], str] | None = None,
) -> list[dict]:
    """
    Загружает исторические котировки.

    Поддерживает первоначальную
    и инкрементальную загрузку.
    """

    params = {"symbol": symbol, "interval": interval, "outputsize": outputsize}

    if start_date is not None:
        params["start_date"] = start_date

    if end_date is not None:
        params["end_date"] = end_date

    response = client.get_time_series(**params)
    if archive_response is not None:
        archive_response(
            time_series_params(symbol, interval, outputsize, start_date, end_date),
            response,
        )
    return extract_historical_records(response, symbol)


def extract_historical_records(response: dict, symbol: str) -> list[dict]:
    values = response.get("values")

    if not isinstance(values, list):
        raise ValueError(
            f"Некорректный ответ API для {symbol}: отсутствует список values"
        )

    records = []
    for index, value in enumerate(values, start=1):
        if not isinstance(value, dict):
            raise OHLCVQualityError(f"row={index} rule=record_must_be_object")
        records.append({**value, "symbol": symbol})

    return records


def validate_record_dates(records: list[dict], start: date, end: date) -> None:
    for index, record in enumerate(records, start=1):
        try:
            record_date = date.fromisoformat(record["datetime"])
        except (KeyError, TypeError, ValueError):
            raise OHLCVQualityError(
                f"row={index} rule=datetime_must_be_iso_date"
            ) from None
        if not start <= record_date <= end:
            raise OHLCVQualityError(
                f"row={index} date={record_date} rule=outside_backfill_range"
            )


def records_from_archive(request: dict, response: dict) -> list[dict]:
    if request["interval"] != "1day":
        raise ValueError("Replay requires a daily time_series response")
    records = extract_historical_records(response, request["symbol"])
    if "start_date" in request and "end_date" in request:
        start = datetime.fromisoformat(request["start_date"]).date()
        end = datetime.fromisoformat(request["end_date"]).date()
        validate_record_dates(records, start, end)
    return records
