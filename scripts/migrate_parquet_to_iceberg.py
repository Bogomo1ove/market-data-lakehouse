import pyarrow as pa
import polars as pl

from pyiceberg.catalog.rest import RestCatalog

from app.common.config import (
    S3_ENDPOINT_URL,
    S3_ACCESS_KEY,
    S3_SECRET_KEY,
    S3_REGION,
)
from app.storage.s3_client import S3Storage


# Подключаемся к Iceberg Catalog

def main():
    catalog = RestCatalog(
        name="seaweedfs",
        uri="http://localhost:8181",
        warehouse="s3://market-data-iceberg",
        credential=f"{S3_ACCESS_KEY}:{S3_SECRET_KEY}",
        **{
            "s3.endpoint": S3_ENDPOINT_URL,
            "s3.access-key-id": S3_ACCESS_KEY,
            "s3.secret-access-key": S3_SECRET_KEY,
            "s3.path-style-access": "true",
            "s3.region": S3_REGION,
        },
    )

    # Получаем существующую таблицу
    table = catalog.load_table("market_data.ohlcv")

    # Не допускаем повторную миграцию
    current_rows = table.scan().to_arrow().num_rows

    if current_rows > 0:
        raise RuntimeError(
            f"Iceberg table уже содержит {current_rows} записей. "
            "Миграция отменена."
        )

    # Подключаемся к S3
    storage = S3Storage()

    symbols = ["AAPL", "MSFT", "NVDA"]

    arrow_tables = []

    for symbol in symbols:
        object_key = f"processed/{symbol}_1day.parquet"

        print(f"Загружаем {object_key}...")

        if not storage.object_exists(object_key):
            raise FileNotFoundError(
                f"Parquet-файл не найден: {object_key}"
            )

        parquet_buffer = storage.download_object(object_key)

        df = pl.read_parquet(parquet_buffer)

        if df.is_empty():
            print(f"{symbol}: файл пустой, пропускаем")
            continue

        # Приводим данные к ожидаемой схеме Iceberg
        df = df.select(
            pl.col("symbol").cast(pl.String),
            pl.col("datetime").cast(pl.Date),
            pl.col("open").cast(pl.Float64),
            pl.col("high").cast(pl.Float64),
            pl.col("low").cast(pl.Float64),
            pl.col("close").cast(pl.Float64),
            pl.col("volume").cast(pl.Int64),
        )

        arrow_table = df.to_arrow()

        # Приводим Arrow-схему к схеме Iceberg
        arrow_table = arrow_table.cast(
            table.schema().as_arrow()
        )

        arrow_tables.append(arrow_table)

        print(f"{symbol}: {df.height} записей")

    if not arrow_tables:
        raise RuntimeError("Нет данных для миграции")

    # Объединяем данные всех инструментов
    combined_table = pa.concat_tables(arrow_tables)

    print(f"\nВсего подготовлено записей: {combined_table.num_rows}")

    # Записываем данные в Iceberg
    table.append(
        combined_table,
        snapshot_properties={
            "migration": "initial_parquet_import",
            "source": "seaweedfs",
        },
    )

    # Проверяем результат
    table = catalog.load_table("market_data.ohlcv")

    result = table.scan().to_arrow()

    print("\nМиграция завершена!")
    print(f"Записей в Iceberg: {result.num_rows}")
    print(f"Снимков таблицы: {len(table.metadata.snapshots)}")

    print("\nКоличество записей по инструментам:")

    for symbol in symbols:
        count = result.filter(
            pa.compute.equal(result["symbol"], symbol)
        ).num_rows

        print(f"{symbol}: {count}")


if __name__ == "__main__":
    main()
