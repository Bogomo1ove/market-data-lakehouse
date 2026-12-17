import argparse
import logging
import time
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import polars as pl
import requests
from botocore.exceptions import BotoCoreError, ClientError
from pyiceberg.exceptions import (
    CommitFailedException,
    NoSuchTableError,
    RESTError,
    ValidationError,
    ValidationException,
)

from app.common.config import ICEBERG_TABLE
from app.common.logger import setup_logging
from app.ingestion.client import (
    TwelveDataAPIError,
    TwelveDataClient,
)
from app.ingestion.historical_loader import load_historical_data, validate_record_dates
from app.processing.ohlcv import OHLCVQualityError
from app.processing.parquet_writer import write_to_parquet_buffer
from app.storage.bronze import BronzeStorage, BronzeWriteError
from app.storage.iceberg_client import IcebergStorage
from app.storage.s3_client import S3Storage

logger = logging.getLogger(__name__)


SYMBOLS = ["AAPL", "MSFT", "NVDA"]
INTERVAL = "1day"
OUTPUTSIZE = 100

OVERLAP_DAYS = 7
MAX_BACKFILL_DAYS = 90


class PipelineExecutionError(Exception):
    """Ошибка частичного или полного выполнения pipeline."""


def run_pipeline(
    symbols: list[str],
    interval: str,
    outputsize: int,
    *,
    start_date: date | None = None,
    end_date: date | None = None,
    backend: str = "parquet",
    iceberg_table: str = ICEBERG_TABLE,
    archive_bronze: bool = False,
) -> None:

    if backend not in {"parquet", "iceberg"}:
        raise ValueError(f"Unknown storage backend: {backend}")

    # 1. Проверяем параметры
    if not symbols:
        raise ValueError("Список инструментов не должен быть пустым")

    if interval != "1day":
        raise ValueError("Инкрементальный pipeline пока поддерживает только 1day")

    today = datetime.now(ZoneInfo("America/New_York")).date()
    if start_date is not None:
        if end_date is None or start_date > end_date:
            raise ValueError("Backfill requires ordered start_date and end_date")
        if (end_date - start_date).days >= MAX_BACKFILL_DAYS:
            raise ValueError(
                f"Backfill can cover at most {MAX_BACKFILL_DAYS} calendar days"
            )
        if end_date >= today:
            raise ValueError("Backfill end_date must be before today in New York")

    # Для текущих американских акций используем дату Нью-Йорка
    target_end_date = end_date if end_date is not None else today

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

    try:
        bronze = BronzeStorage() if archive_bronze else None
        if backend == "iceberg":
            try:
                iceberg = IcebergStorage(iceberg_table)
            except (RESTError, requests.RequestException, ValueError) as exc:
                raise PipelineExecutionError(
                    f"Iceberg catalog initialization failed: {type(exc).__name__}"
                ) from None
        else:
            storage = S3Storage()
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
                if backend == "iceberg":
                    latest_date = (
                        None
                        if start_date is not None
                        else iceberg.get_latest_date(symbol)
                    )
                else:
                    object_key = f"processed/{symbol}_{interval}.parquet"
                    existing_df = None
                    latest_date = None
                    if storage.object_exists(object_key):
                        existing_df = pl.read_parquet(
                            storage.download_object(object_key)
                        )
                        if not existing_df.is_empty():
                            latest_date = existing_df["datetime"].max()

                if latest_date is None and start_date is None:
                    logger.info("Первоначальная загрузка: symbol=%s", symbol)

                # Общие параметры загрузки
                load_params = {
                    "client": client,
                    "symbol": symbol,
                    "interval": interval,
                    "outputsize": outputsize,
                }

                # Определяем тип загрузки
                if start_date is not None:
                    logger.info(
                        "Historical backfill: symbol=%s, start=%s, end=%s",
                        symbol,
                        start_date,
                        target_end_date,
                    )
                    load_params["start_date"] = f"{start_date.isoformat()}T00:00:00"
                    load_params["end_date"] = f"{target_end_date.isoformat()}T23:59:59"

                elif latest_date is not None:
                    overlap_start = latest_date - timedelta(days=OVERLAP_DAYS)

                    logger.info(
                        "Инкрементальная загрузка: "
                        "symbol=%s, last_date=%s, start_date=%s",
                        symbol,
                        latest_date,
                        overlap_start,
                    )

                    load_params["start_date"] = overlap_start.isoformat()
                    load_params["end_date"] = f"{target_end_date.isoformat()}T23:59:59"

                # Загружаем котировки
                if bronze is not None:
                    load_params["archive_response"] = bronze.save
                records = load_historical_data(**load_params)
                if start_date is not None:
                    validate_record_dates(records, start_date, target_end_date)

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

                elif backend == "iceberg":
                    result = iceberg.upsert(records)
                    logger.info(
                        "Iceberg upsert: symbol=%s, inserted=%d, updated=%d",
                        symbol,
                        result.rows_inserted,
                        result.rows_updated,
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
                        "Parquet успешно сохранён в S3: symbol=%s, key=%s",
                        symbol,
                        object_key,
                    )

            except BronzeWriteError as exc:
                logger.error("Bronze archive failed: symbol=%s %s", symbol, exc)
                failed_symbols.append(symbol)
                continue

            except OHLCVQualityError as exc:
                logger.error("OHLCV batch rejected: symbol=%s %s", symbol, exc)
                failed_symbols.append(symbol)
                continue

            # Обработка ошибок отдельного инструмента
            except (
                requests.RequestException,
                TwelveDataAPIError,
                ValueError,
                pl.exceptions.PolarsError,
                OSError,
                BotoCoreError,
                ClientError,
                CommitFailedException,
                NoSuchTableError,
                RESTError,
                ValidationError,
                ValidationException,
            ) as exc:
                if backend == "iceberg":
                    logger.error(
                        "Ошибка обработки инструмента: symbol=%s, type=%s",
                        symbol,
                        type(exc).__name__,
                    )
                else:
                    logger.exception("Ошибка обработки инструмента: symbol=%s", symbol)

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
    parser = argparse.ArgumentParser(description="Load daily OHLCV data")
    parser.add_argument("--backend", choices=("parquet", "iceberg"), default="parquet")
    args = parser.parse_args()
    setup_logging()

    run_pipeline(
        symbols=SYMBOLS,
        interval=INTERVAL,
        outputsize=OUTPUTSIZE,
        backend=args.backend,
        archive_bronze=args.backend == "iceberg",
    )
