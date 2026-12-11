from datetime import date
from io import BytesIO
from pathlib import Path

import polars as pl


def get_latest_date(file_path: str | Path) -> date | None:
    """
    Возвращает максимальную дату из локального Parquet.

    Если файла нет или в нём нет дат,
    возвращает None.
    """
    file_path = Path(file_path)

    if not file_path.exists():
        return None

    result = (
        pl.scan_parquet(file_path)
        .select(pl.col("datetime").max())
        .collect()
    )

    return result.item()


def get_latest_date_from_buffer(data: BytesIO) -> date | None:
    """
    Возвращает максимальную дату из Parquet в памяти.
    """
    data.seek(0)

    df = pl.read_parquet(data)

    if df.is_empty():
        return None

    return df.select(
        pl.col("datetime").max()
    ).item()