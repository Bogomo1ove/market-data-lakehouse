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
API_BASE_URL = os.getenv("API_BASE_URL", "https://api.twelvedata.com").rstrip("/")


# Настройки S3-хранилища
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "http://localhost:8333")

S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY")

S3_BUCKET = os.getenv("S3_BUCKET", "market-data")

S3_REGION = os.getenv("S3_REGION", "us-east-1")

ICEBERG_CATALOG_URI = os.getenv("ICEBERG_CATALOG_URI", "http://localhost:8181").rstrip(
    "/"
)
ICEBERG_OAUTH2_URI = os.getenv(
    "ICEBERG_OAUTH2_URI", f"{ICEBERG_CATALOG_URI}/v1/oauth/tokens"
)
ICEBERG_WAREHOUSE = os.getenv("ICEBERG_WAREHOUSE", "s3://market-data-iceberg")
ICEBERG_TABLE = os.getenv("ICEBERG_TABLE", "market_data.ohlcv")
GOLD_DAILY_RETURNS_TABLE = os.getenv(
    "GOLD_DAILY_RETURNS_TABLE", "market_gold.daily_returns"
)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
KAFKA_PRICE_TOPIC = os.getenv("KAFKA_PRICE_TOPIC", "market.prices.raw")
KAFKA_BRONZE_GROUP = os.getenv("KAFKA_BRONZE_GROUP", "market-bronze-prices")
