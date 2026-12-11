import logging
import time

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import polars as pl
import requests

from botocore.exceptions import BotoCoreError, ClientError

from app.common.logger import setup_logging

from app.ingestion.client import (
    TwelveDataClient,
    TwelveDataAPIError,
)

from app.ingestion.historical_loader import load_historical_data

from app.processing.parquet_writer import write_to_parquet_buffer

from app.storage.s3_client import S3Storage


logger = logging.getLogger(__name__)


SYMBOLS = ["AAPL", "MSFT", "NVDA"]
INTERVAL = "1day"
OUTPUTSIZE = 100

OVERLAP_DAYS = 7


class PipelineExecutionError(Exception):
    """Ошибка частичного или полного выполнения pipeline."""


def run_pipeline(
    symbols: list[str],
    interval: str,
    outputsize: int,
    *,
    end_date: date | None = None,
) -> None:

    # 1. Проверяем параметры
    if not symbols:
        raise ValueError("Список инструментов не должен быть пустым")

    if interval != "1day":
        raise ValueError(
            "Инкрементальный pipeline пока поддерживает только 1day"
        )

    # Для текущих американских акций используем дату Нью-Йорка
    target_end_date = (
        end_date
        if end_date is not None
        else datetime.now(
            ZoneInfo("America/New_York")
        ).date()
    )

    pipeline_start = time.perf_counter()

    successful_symbols = []
    failed_symbols = []

    logger.info(
        "Запуск pipeline: symbols=%s, interval=%s, outputsize=%s",
        symbols,
        interval,
        outputsize,
    )

    # 2. Создаём клиентов
    client = TwelveDataClient(
        timeout=10,
        max_retries=2,
        backoff_factor=1.0,
        max_retry_delay=30.0,
    )

    storage = S3Storage()

    try:

        # 3. Проверяем подключение к S3
        storage.check_connection()

        logger.info("Подключение к S3 успешно")

        # 4. Обрабатываем инструменты
        for symbol in symbols:

            symbol_start = time.perf_counter()

            logger.info(
                "Начинаем обработку: symbol=%s",
                symbol,
            )

            try:

                # Формируем ключ объекта в S3
                object_key = (
                    f"processed/{symbol}_{interval}.parquet"
                )

                # Проверяем наличие Parquet в S3
                object_exists = storage.object_exists(object_key)

                existing_df = None
                latest_date = None

                if object_exists:

                    logger.info(
                        "Найден существующий Parquet: symbol=%s",
                        symbol,
                    )

                    # Скачиваем Parquet непосредственно в память
                    parquet_buffer = storage.download_object(object_key)

                    # Читаем Parquet через Polars
                    existing_df = pl.read_parquet(parquet_buffer)

                    # Получаем последнюю дату из DataFrame
                    if not existing_df.is_empty():

                        latest_date = existing_df.select(
                            pl.col("datetime").max()
                        ).item()

                    logger.info(
                        "Последняя сохранённая дата: symbol=%s, date=%s",
                        symbol,
                        latest_date,
                    )

                else:

                    logger.info(
                        "Parquet не найден. Первоначальная загрузка: "
                        "symbol=%s",
                        symbol,
                    )

                # Общие параметры загрузки
                load_params = {
                    "client": client,
                    "symbol": symbol,
                    "interval": interval,
                    "outputsize": outputsize,
                }

                # Определяем тип загрузки
                if latest_date is not None:

                    start_date = (
                        latest_date - timedelta(days=OVERLAP_DAYS)
                    )

                    logger.info(
                        "Инкрементальная загрузка: "
                        "symbol=%s, last_date=%s, start_date=%s",
                        symbol,
                        latest_date,
                        start_date,
                    )

                    load_params["start_date"] = start_date.isoformat()
                    load_params["end_date"] = target_end_date.isoformat()

                # Загружаем котировки
                records = load_historical_data(**load_params)

                logger.info(
                    "Получено записей: symbol=%s, count=%s",
                    symbol,
                    len(records),
                )

                # Если новых данных нет, ничего не перезаписываем
                if not records:

                    logger.info(
                        "Нет записей для обновления: symbol=%s",
                        symbol,
                    )

                else:

                    # Объединяем старые и новые данные в Polars
                    parquet_buffer = write_to_parquet_buffer(
                        records=records,
                        existing_df=existing_df,
                    )

                    # Загружаем готовый Parquet в S3
                    storage.upload_object(
                        data=parquet_buffer,
                        key=object_key,
                    )

                    logger.info(
                        "Parquet успешно сохранён в S3: "
                        "symbol=%s, key=%s",
                        symbol,
                        object_key,
                    )

            # Обработка ошибок отдельного инструмента
            except (
                requests.RequestException,
                TwelveDataAPIError,
                ValueError,
                pl.exceptions.PolarsError,
                OSError,
                BotoCoreError,
                ClientError,
            ):

                logger.exception(
                    "Ошибка обработки инструмента: symbol=%s",
                    symbol,
                )

                failed_symbols.append(symbol)

                continue

            successful_symbols.append(symbol)

            duration = time.perf_counter() - symbol_start

            logger.info(
                "Обработка завершена: symbol=%s, duration=%.2f sec",
                symbol,
                duration,
            )

    finally:

        client.close()

        logger.info("HTTP-сессия закрыта")

    total_duration = time.perf_counter() - pipeline_start

    logger.info(
        "Результат pipeline: successful=%s, failed=%s, duration=%.2f sec",
        successful_symbols,
        failed_symbols,
        total_duration,
    )

    if failed_symbols:

        raise PipelineExecutionError(
            f"Не удалось обработать инструменты: {failed_symbols}"
        )

    logger.info("Pipeline успешно завершён")


if __name__ == "__main__":

    setup_logging()

    run_pipeline(
        symbols=SYMBOLS,
        interval=INTERVAL,
        outputsize=OUTPUTSIZE,
    )