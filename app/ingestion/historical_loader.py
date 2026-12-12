from app.ingestion.client import TwelveDataClient
from app.processing.ohlcv import OHLCVQualityError


def load_historical_data(
    client: TwelveDataClient,
    symbol: str,
    interval: str = "1day",
    outputsize: int = 100,
    start_date: str | None = None,
    end_date: str | None = None
) -> list[dict]:
    """
    Загружает исторические котировки.

    Поддерживает первоначальную
    и инкрементальную загрузку.
    """

    params = {
        "symbol": symbol,
        "interval": interval,
        "outputsize": outputsize
    }

    if start_date is not None:
        params["start_date"] = start_date

    if end_date is not None:
        params["end_date"] = end_date

    response = client.get_time_series(**params)

    values = response.get("values")

    if not isinstance(values, list):
        raise ValueError(
            f"Некорректный ответ API для {symbol}: "
            "отсутствует список values"
        )

    records = []
    for index, value in enumerate(values, start=1):
        if not isinstance(value, dict):
            raise OHLCVQualityError(f"row={index} rule=record_must_be_object")
        records.append({**value, "symbol": symbol})

    return records
