import os
from pathlib import Path

from dotenv import load_dotenv


# Определяем корневую директорию проекта
BASE_DIR = Path(__file__).resolve().parents[2]

# Загружаем переменные из .env
ENV_FILE = BASE_DIR / ".env"
load_dotenv(ENV_FILE)

# Настройки API
API_KEY = os.getenv("API_KEY")
API_BASE_URL = os.getenv(
    "API_BASE_URL",
    "https://api.twelvedata.com"
).rstrip("/")


# Проверяем наличие API-ключа
if not API_KEY:
    raise ValueError("API_KEY не найден в файле .env")

# Настройки S3-хранилища
S3_ENDPOINT_URL = os.getenv(
    "S3_ENDPOINT_URL",
    "http://localhost:8333"
)

S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY")

S3_BUCKET = os.getenv("S3_BUCKET", "market-data")

S3_REGION = os.getenv("S3_REGION", "us-east-1")

ICEBERG_CATALOG_URI = os.getenv(
    "ICEBERG_CATALOG_URI", "http://localhost:8181"
).rstrip("/")
ICEBERG_OAUTH2_URI = os.getenv(
    "ICEBERG_OAUTH2_URI", f"{ICEBERG_CATALOG_URI}/v1/oauth/tokens"
)
ICEBERG_WAREHOUSE = os.getenv("ICEBERG_WAREHOUSE", "s3://market-data-iceberg")
ICEBERG_TABLE = os.getenv("ICEBERG_TABLE", "market_data.ohlcv")
