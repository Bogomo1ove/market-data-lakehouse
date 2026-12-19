import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlsplit

import duckdb

from app.common import config


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def iceberg_table_name(identifier: str) -> str:
    parts = identifier.split(".")
    if len(parts) != 2 or not all(parts):
        raise ValueError("Provide an Iceberg table as namespace.table")
    return "lakehouse." + ".".join(
        '"' + part.replace('"', '""') + '"' for part in parts
    )


def attach_iceberg(connection: duckdb.DuckDBPyConnection) -> None:
    if not config.S3_ACCESS_KEY or not config.S3_SECRET_KEY:
        raise ValueError("S3 credentials are not configured")
    endpoint = urlsplit(config.S3_ENDPOINT_URL)
    if (
        endpoint.scheme not in {"http", "https"}
        or not endpoint.hostname
        or endpoint.username is not None
        or endpoint.path not in {"", "/"}
        or endpoint.query
        or endpoint.fragment
    ):
        raise ValueError("Configure an S3 endpoint with an HTTP(S) host and port")

    for extension in ("httpfs", "avro", "iceberg"):
        connection.execute(f"INSTALL {extension}")
        connection.execute(f"LOAD {extension}")

    access_key = _literal(config.S3_ACCESS_KEY)
    secret_key = _literal(config.S3_SECRET_KEY)
    ssl = "true" if endpoint.scheme == "https" else "false"
    try:
        connection.execute(f"""
            CREATE TEMP SECRET lakehouse_s3 (
                TYPE s3, KEY_ID {access_key}, SECRET {secret_key},
                REGION {_literal(config.S3_REGION)},
                ENDPOINT {_literal(endpoint.netloc)}, URL_STYLE 'path', USE_SSL {ssl},
                SCOPE {_literal(config.ICEBERG_WAREHOUSE.rstrip("/") + "/")}
            )
        """)
        connection.execute(f"""
            CREATE TEMP SECRET lakehouse_catalog (
                TYPE iceberg, CLIENT_ID {access_key}, CLIENT_SECRET {secret_key},
                OAUTH2_SERVER_URI {_literal(config.ICEBERG_OAUTH2_URI)},
                OAUTH2_SCOPE 'catalog'
            )
        """)
        connection.execute(f"""
            ATTACH {_literal(config.ICEBERG_WAREHOUSE)} AS lakehouse (
                TYPE iceberg, URI {_literal(config.ICEBERG_CATALOG_URI)},
                SECRET lakehouse_catalog, ACCESS_DELEGATION_MODE 'none', READ_ONLY
            )
        """)
    except duckdb.Error as exc:
        # DDL errors can include the original SQL, including secret values.
        message = str(exc)
        for secret in (
            config.S3_ACCESS_KEY,
            config.S3_SECRET_KEY,
            access_key,
            secret_key,
        ):
            message = message.replace(secret, "[redacted]")
        raise RuntimeError(f"DuckDB catalog setup failed: {message}") from None


@contextmanager
def open_lakehouse() -> Iterator[duckdb.DuckDBPyConnection]:
    extension_dir = Path(sys.prefix) / "duckdb-extensions"
    with duckdb.connect(
        config={
            "extension_directory": str(extension_dir),
            "custom_extension_repository": "https://extensions.duckdb.org",
        }
    ) as connection:
        attach_iceberg(connection)
        yield connection
