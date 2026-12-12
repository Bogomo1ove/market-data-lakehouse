import logging
import os
import tempfile
from io import BytesIO
from pathlib import Path

import polars as pl

from app.processing.ohlcv import OHLCV_KEY, normalize_ohlcv


logger = logging.getLogger(__name__)


def write_to_parquet(
    records: list[dict],
    file_path: str | Path
) -> None:
    """
    Объединяет новые котировки с существующими,
    удаляет дубликаты и атомарно обновляет Parquet.
    """

    df = normalize_ohlcv(records)

    # 6. Подготавливаем путь
    file_path = Path(file_path)

    file_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    # 7. Если файл существует, читаем старые данные
    if file_path.exists():

        existing_df = pl.read_parquet(file_path)

        # Проверяем совместимость схем
        if existing_df.schema != df.schema:
            raise ValueError(
                "Схема существующего Parquet "
                "не совпадает со схемой новых данных"
            )

        # Объединяем старые и новые записи
        df = pl.concat(
            [existing_df, df],
            how="vertical"
        )

    # 8. Удаляем дубликаты
    df = df.unique(
        subset=OHLCV_KEY,
        keep="last",
        maintain_order=True
    )

    # 9. Сортируем записи
    df = df.sort(
        ["symbol", "datetime"]
    )

    # 10. Создаём временный файл
    with tempfile.NamedTemporaryFile(
        mode="wb",
        dir=file_path.parent,
        prefix=f".{file_path.stem}.",
        suffix=".tmp",
        delete=False
    ) as temp_file:

        temp_path = Path(temp_file.name)

    try:
        # 11. Записываем данные во временный Parquet
        df.write_parquet(
            temp_path,
            compression="zstd"
        )

        # 12. Заменяем основной файл
        os.replace(
            temp_path,
            file_path
        )

    finally:
        # Удаляем временный файл, если он остался
        temp_path.unlink(missing_ok=True)

    logger.info(
        "Parquet обновлён: path=%s, total_rows=%s",
        file_path,
        df.height
    )

def write_to_parquet_buffer(
    records: list[dict],
    existing_df: pl.DataFrame | None = None,
) -> BytesIO:
    """
    Объединяет новые котировки с существующими данными
    и возвращает Parquet в буфере оперативной памяти.
    """

    df = normalize_ohlcv(records)

    # 6. Объединяем с существующими данными
    if existing_df is not None:

        if existing_df.schema != df.schema:
            raise ValueError(
                "Схема существующего Parquet "
                "не совпадает со схемой новых данных"
            )

        df = pl.concat(
            [existing_df, df],
            how="vertical"
        )

    # 7. Удаляем дубликаты
    df = df.unique(
        subset=OHLCV_KEY,
        keep="last",
        maintain_order=True
    )

    # 8. Сортируем записи
    df = df.sort(
        ["symbol", "datetime"]
    )

    # 9. Записываем Parquet в оперативную память
    buffer = BytesIO()

    df.write_parquet(
        buffer,
        compression="zstd"
    )

    buffer.seek(0)

    logger.info(
        "Parquet подготовлен в памяти: total_rows=%s",
        df.height
    )

    return buffer