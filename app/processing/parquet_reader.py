from datetime import date
from pathlib import Path

import polars as pl


def get_latest_date(file_path: str | Path) -> date | None:
    """
    Возвращает максимальную дату из Parquet.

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