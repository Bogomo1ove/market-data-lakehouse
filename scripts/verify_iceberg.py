import polars as pl

from app.storage.iceberg_client import IcebergStorage
from app.storage.s3_client import S3Storage


def main():
    iceberg = IcebergStorage()
    table = iceberg.load_table()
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
