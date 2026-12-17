from datetime import date
from io import BytesIO

import polars as pl

from app.processing.parquet_reader import get_latest_date_from_buffer
from app.storage.s3_client import S3Storage


def main():
    storage = S3Storage()

    object_key = "test/parquet/integration_test.parquet"

    # 1. Создаём тестовый DataFrame
    df = pl.DataFrame(
        {
            "symbol": ["AAPL", "AAPL", "AAPL"],
            "datetime": [
                date(2026, 12, 9),
                date(2026, 12, 10),
                date(2026, 12, 11),
            ],
            "open": [250.0, 251.0, 252.0],
            "high": [255.0, 256.0, 257.0],
            "low": [248.0, 249.0, 250.0],
            "close": [254.0, 255.0, 256.0],
            "volume": [1000000, 1100000, 1200000],
        }
    )

    print("DataFrame created: OK")

    # 2. Записываем Parquet в память
    buffer = BytesIO()
    df.write_parquet(buffer, compression="zstd")
    buffer.seek(0)

    print("Parquet created in memory: OK")

    # 3. Загружаем в S3
    storage.upload_object(buffer, object_key)

    print("Upload to S3: OK")

    # 4. Проверяем существование объекта
    if not storage.object_exists(object_key):
        raise RuntimeError("Object not found in S3")

    print("Object exists: OK")

    # 5. Скачиваем Parquet в память
    downloaded_buffer = storage.download_object(object_key)

    print("Download from S3: OK")

    # 6. Читаем через Polars
    downloaded_df = pl.read_parquet(downloaded_buffer)

    print("Polars read: OK")

    # 7. Проверяем содержимое
    if not downloaded_df.equals(df):
        raise RuntimeError("Downloaded DataFrame does not match")

    print("DataFrame verification: OK")

    # 8. Проверяем получение последней даты
    latest_date = get_latest_date_from_buffer(downloaded_buffer)

    if latest_date != date(2026, 12, 11):
        raise RuntimeError(f"Unexpected latest date: {latest_date}")

    print("Latest date verification: OK")

    print("\nALL CHECKS PASSED")


if __name__ == "__main__":
    main()
