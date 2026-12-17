import gzip
import json
import logging
from datetime import UTC, datetime
from io import BytesIO
from urllib.parse import quote
from uuid import uuid4

from botocore.exceptions import BotoCoreError, ClientError

from app.storage.s3_client import S3Storage

logger = logging.getLogger(__name__)


class BronzeWriteError(OSError):
    """The raw response could not be archived."""


class BronzeStorage:
    def __init__(self, storage: S3Storage | None = None) -> None:
        self.storage = storage if storage is not None else S3Storage()

    def save(self, request: dict[str, str | int], response: dict) -> str:
        received_at = datetime.now(UTC)
        symbol = quote(str(request["symbol"]), safe="")
        interval = quote(str(request["interval"]), safe="")
        key = (
            f"bronze/twelve_data/time_series/received_date={received_at.date()}/"
            f"symbol={symbol}/interval={interval}/{uuid4().hex}.json.gz"
        )
        document = {
            "format_version": 1,
            "source": "twelve_data/time_series",
            "received_at": received_at.isoformat(),
            "request": request,
            "response": response,
        }
        self._upload(key, document)
        logger.info("Bronze response archived: key=%s", key)
        return key

    def save_price_event(
        self,
        *,
        symbol: str,
        event_time: datetime,
        received_at: datetime,
        message: str,
        key: str | None = None,
    ) -> str:
        if key is None:
            key = (
                f"bronze/twelve_data/quotes/price/received_date={received_at.date()}/"
                f"symbol={quote(symbol, safe='')}/{uuid4().hex}.json.gz"
            )
        self._upload(
            key,
            {
                "format_version": 1,
                "source": "twelve_data/quotes/price",
                "symbol": symbol,
                "event_time": event_time.isoformat(),
                "received_at": received_at.isoformat(),
                "message": message,
            },
        )
        logger.info("Bronze price event archived: key=%s", key)
        return key

    def _upload(self, key: str, document: dict) -> None:
        try:
            payload = gzip.compress(
                json.dumps(document, ensure_ascii=False).encode(), mtime=0
            )
            self.storage.upload_object(BytesIO(payload), key)
        except (BotoCoreError, ClientError, OSError) as exc:
            raise BronzeWriteError(f"key={key} type={type(exc).__name__}") from None

    def load(self, key: str) -> tuple[dict, dict]:
        with self.storage.download_object(key) as payload:
            document = json.loads(gzip.decompress(payload.read()))
        if (
            not isinstance(document, dict)
            or document.get("format_version") != 1
            or document.get("source") != "twelve_data/time_series"
            or not isinstance(document.get("request"), dict)
            or not isinstance(document.get("response"), dict)
        ):
            raise ValueError("Unsupported Bronze archive format")
        return document["request"], document["response"]
