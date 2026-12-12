import polars as pl

from pyiceberg.catalog.rest import RestCatalog

from app.common.config import (
    S3_ENDPOINT_URL,
    S3_ACCESS_KEY,
    S3_SECRET_KEY,
    S3_REGION,
)
from app.storage.s3_client import S3Storage


# Подключение к Iceberg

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

    table = catalog.load_table("market_data.ohlcv")
    storage = S3Storage()

    symbols = ["AAPL", "MSFT", "NVDA"]

    # Читаем исходные Parquet-файлы
    source_frames = []

    for symbol in symbols:
        buffer = storage.download_object(
            f"processed/{symbol}_1day.parquet"
        )

        source_frames.append(pl.read_parquet(buffer))

    source_df = (
        pl.concat(source_frames)
        .sort(["symbol", "datetime"])
    )

    # Читаем Iceberg
    iceberg_arrow = table.scan().to_arrow()
    iceberg_df = (
        pl.from_arrow(iceberg_arrow)
        .sort(["symbol", "datetime"])
    )

    # Проверяем количество строк
    print("Source rows:", source_df.height)
    print("Iceberg rows:", iceberg_df.height)

    assert source_df.height == iceberg_df.height

    # Проверяем отсутствие дублей
    duplicates = iceberg_df.select(
        pl.struct(["symbol", "datetime"]).is_duplicated().sum()
    ).item()

    print("Duplicates:", duplicates)

    assert duplicates == 0

    # Проверяем совпадение данных
    assert source_df.equals(iceberg_df)

    print("\nSource and Iceberg data match!")

    # Проверяем snapshots
    snapshots = table.metadata.snapshots

    assert snapshots, "Expected at least one Iceberg snapshot"

    print("Snapshots:", len(snapshots))

    for snapshot in snapshots:
        print(
            f"Snapshot ID: {snapshot.snapshot_id}, "
            f"Timestamp: {snapshot.timestamp_ms}"
        )

    print("\nALL CHECKS PASSED")


if __name__ == "__main__":
    main()
