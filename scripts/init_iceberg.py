from app.storage.iceberg_client import IcebergStorage
from app.storage.s3_client import S3Storage


def main():
    table = IcebergStorage().create_table()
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
