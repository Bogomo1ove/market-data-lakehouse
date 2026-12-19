import duckdb
from dbt.adapters.duckdb.plugins import BasePlugin

from app.analytics.duckdb_connection import attach_iceberg


class Plugin(BasePlugin):
    """Reuse the read-only lakehouse connection in dbt worker connections."""

    def configure_connection(self, conn: duckdb.DuckDBPyConnection) -> None:
        attach_iceberg(conn)
