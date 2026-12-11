from pathlib import Path
from io import BytesIO
import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

from app.common.config import (
    S3_ACCESS_KEY,
    S3_BUCKET,
    S3_ENDPOINT_URL,
    S3_REGION,
    S3_SECRET_KEY,
)


class S3Storage:
    def __init__(self):
        if not S3_ACCESS_KEY or not S3_SECRET_KEY:
            raise ValueError("S3 credentials are not configured")

        self.bucket = S3_BUCKET

        self.client = boto3.client(
            "s3",
            endpoint_url=S3_ENDPOINT_URL,
            aws_access_key_id=S3_ACCESS_KEY,
            aws_secret_access_key=S3_SECRET_KEY,
            region_name=S3_REGION,
            config=Config(signature_version="s3v4"),
        )

    def check_connection(self) -> bool:
        self.client.head_bucket(Bucket=self.bucket)
        return True

    def object_exists(self, key: str) -> bool:
        try:
            self.client.head_object(
                Bucket=self.bucket,
                Key=key,
            )
            return True

        except ClientError as error:
            status_code = error.response.get("ResponseMetadata", {}).get(
                "HTTPStatusCode"
            )

            error_code = error.response.get("Error", {}).get("Code")

            if status_code == 404 or error_code in {
                "404",
                "NoSuchKey",
                "NotFound",
            }:
                return False

            raise

    def upload_file(
        self,
        local_path: str | Path,
        key: str,
    ) -> None:
        local_path = Path(local_path)

        if not local_path.is_file():
            raise FileNotFoundError(
                f"Local file not found: {local_path}"
            )

        self.client.upload_file(
            str(local_path),
            self.bucket,
            key,
        )

    def download_file(
        self,
        key: str,
        local_path: str | Path,
    ) -> None:
        local_path = Path(local_path)
        local_path.parent.mkdir(parents=True, exist_ok=True)

        self.client.download_file(
            self.bucket,
            key,
            str(local_path),
        )

    def download_object(self, key: str) -> BytesIO:
        """
        Скачивает объект из S3 в буфер оперативной памяти.
        """
        response = self.client.get_object(
            Bucket=self.bucket,
            Key=key,
        )

        data = response["Body"].read()

        return BytesIO(data)

    def upload_object(
        self,
        data: BytesIO,
        key: str,
    ) -> None:
        """
        Загружает объект из буфера оперативной памяти в S3.
        """
        data.seek(0)

        self.client.upload_fileobj(
            data,
            self.bucket,
            key,
        )