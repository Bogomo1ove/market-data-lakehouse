import polars as pl


OHLCV_KEY = ("symbol", "datetime")

REQUIRED_COLUMNS = [
    "symbol",
    "datetime",
    "open",
    "high",
    "low",
    "close",
    "volume",
]


def normalize_ohlcv(records: list[dict]) -> pl.DataFrame:
    # 1. Проверяем наличие новых данных
    if not records:
        raise ValueError("Нет данных для сохранения")

    # 2. Создаём DataFrame
    df = pl.from_dicts(records)

    # 3. Проверяем обязательные колонки
    missing_columns = set(REQUIRED_COLUMNS) - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"Отсутствуют обязательные колонки: {missing_columns}"
        )

    # 4. Приводим данные к единой схеме
    df = df.select(
        pl.col("symbol").cast(pl.String),
        pl.col("datetime").str.to_date(
            "%Y-%m-%d",
            strict=True
        ),
        pl.col("open").cast(pl.Float64, strict=True),
        pl.col("high").cast(pl.Float64, strict=True),
        pl.col("low").cast(pl.Float64, strict=True),
        pl.col("close").cast(pl.Float64, strict=True),
        pl.col("volume").cast(pl.Int64, strict=True),
    )

    # 5. Проверяем ключевые поля
    if df["symbol"].null_count() or df["datetime"].null_count():
        raise ValueError(
            "Поля symbol и datetime не могут содержать NULL"
        )

    return df
