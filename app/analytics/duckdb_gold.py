import argparse
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

import duckdb
import pyarrow as pa

from app.common import config
from app.ingestion.pipeline import SYMBOLS
from app.processing.trading_calendar import completed_sessions

SQL_DIR = config.BASE_DIR / "sql" / "gold"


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


def daily_metrics(
    connection: duckdb.DuckDBPyConnection,
    symbols: list[str],
    start: date,
    end: date,
    *,
    as_of: datetime,
) -> pa.Table:
    if start > end:
        raise ValueError("Start date must be on or before end date")
    sessions = sorted(completed_sessions(start - timedelta(days=60), end, as_of=as_of))
    history = [day for day in sessions if day < start][-19:]
    report = [day for day in sessions if day >= start]
    connection.register(
        "report_sessions",
        pa.table({"session_date": pa.array(history + report, pa.date32())}),
    )
    connection.register(
        "report_symbols",
        pa.table({"symbol": pa.array(sorted(set(symbols)), pa.string())}),
    )
    return connection.sql(
        (SQL_DIR / "daily_metrics.sql").read_text(), params=[start, end]
    ).to_arrow_table()


def period_summary(connection: duckdb.DuckDBPyConnection, daily: pa.Table) -> pa.Table:
    connection.register("report_daily_metrics", daily)
    return connection.sql((SQL_DIR / "period_summary.sql").read_text()).to_arrow_table()


def main() -> None:
    parser = argparse.ArgumentParser(description="Read-only Iceberg Gold analytics")
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--symbols", nargs="+", default=SYMBOLS)
    parser.add_argument("--table", default=config.GOLD_DAILY_RETURNS_TABLE)
    args = parser.parse_args()
    if args.start > args.end:
        parser.error("--start must be on or before --end")

    with open_lakehouse() as connection:
        connection.execute(
            "CREATE TEMP VIEW gold_returns AS SELECT * FROM "
            + iceberg_table_name(args.table)
        )
        daily = daily_metrics(
            connection, args.symbols, args.start, args.end, as_of=datetime.now(UTC)
        )
        connection.from_arrow(period_summary(connection, daily)).show(max_width=240)
        connection.from_arrow(daily).show(max_width=180)


if __name__ == "__main__":
    main()
