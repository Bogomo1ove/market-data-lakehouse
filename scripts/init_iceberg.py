import pyarrow as pa

from pyiceberg.catalog.rest import RestCatalog

from app.common.config import (
    S3_ENDPOINT_URL,
    S3_ACCESS_KEY,
    S3_SECRET_KEY,
    S3_REGION,
)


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

    # Создаём namespace, если его ещё нет
    catalog.create_namespace_if_not_exists("market_data")

    # Описываем схему таблицы
    schema = pa.schema([
        pa.field("symbol", pa.string(), nullable=False),
        pa.field("datetime", pa.date32(), nullable=False),
        pa.field("open", pa.float64()),
        pa.field("high", pa.float64()),
        pa.field("low", pa.float64()),
        pa.field("close", pa.float64()),
        pa.field("volume", pa.int64()),
    ])

    # Создаём таблицу, если её ещё нет
    table = catalog.create_table_if_not_exists(
        identifier="market_data.ohlcv",
        schema=schema,
    )
    # Проверяем наличие исходных Parquet-файлов
    from app.storage.s3_client import S3Storage

    storage = S3Storage()

    symbols = ["AAPL", "MSFT", "NVDA"]

    for symbol in symbols:
        key = f"processed/{symbol}_1day.parquet"
        exists = storage.object_exists(key)
        print(f"{key}: {'OK' if exists else 'NOT FOUND'}")

    # Проверяем количество записей в Iceberg
    arrow_table = table.scan().to_arrow()

    print("Current Iceberg rows:", arrow_table.num_rows)
    print("Iceberg table created successfully!")
    print("Table:", table.name())
    print("Schema:")
    print(table.schema())
    print("Location:", table.location())


if __name__ == "__main__":
    main()
