from datetime import date

import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.expressions import And, EqualTo, GreaterThanOrEqual, LessThanOrEqual
from pyiceberg.table import Table, UpsertResult

from app.common import config
from app.processing.ohlcv import OHLCV_KEY, normalize_ohlcv

OHLCV_SCHEMA = pa.schema(
    [
        pa.field("symbol", pa.string(), nullable=False),
        pa.field("datetime", pa.date32(), nullable=False),
        pa.field("open", pa.float64()),
        pa.field("high", pa.float64()),
        pa.field("low", pa.float64()),
        pa.field("close", pa.float64()),
        pa.field("volume", pa.int64()),
    ]
)


def create_catalog() -> RestCatalog:
    if not config.S3_ACCESS_KEY or not config.S3_SECRET_KEY:
        raise ValueError("S3 credentials are not configured")
    return RestCatalog(
        name="seaweedfs",
        uri=config.ICEBERG_CATALOG_URI,
        warehouse=config.ICEBERG_WAREHOUSE,
        credential=f"{config.S3_ACCESS_KEY}:{config.S3_SECRET_KEY}",
        **{
            "oauth2-server-uri": config.ICEBERG_OAUTH2_URI,
            "s3.endpoint": config.S3_ENDPOINT_URL,
            "s3.access-key-id": config.S3_ACCESS_KEY,
            "s3.secret-access-key": config.S3_SECRET_KEY,
            "s3.region": config.S3_REGION,
            "s3.path-style-access": "true",
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        },
    )


class IcebergStorage:
    def __init__(self, identifier: str = config.ICEBERG_TABLE):
        self.identifier = identifier
        self.catalog = create_catalog()

    def create_table(self) -> Table:
        namespace, _ = self.identifier.rsplit(".", 1)
        self.catalog.create_namespace_if_not_exists(namespace)
        return self.catalog.create_table_if_not_exists(
            self.identifier, schema=OHLCV_SCHEMA
        )

    def load_table(self) -> Table:
        return self.catalog.load_table(self.identifier)

    def get_latest_date(self, symbol: str) -> date | None:
        scan = self.load_table().scan(
            row_filter=EqualTo("symbol", symbol),
            selected_fields=("datetime",),
        )
        latest = None
        with scan.to_arrow_batch_reader() as reader:
            for batch in reader:
                batch_max = pc.max(batch.column(0)).as_py()
                if batch_max is not None and (latest is None or batch_max > latest):
                    latest = batch_max
        return latest

    def upsert(self, records: list[dict]) -> UpsertResult:
        if not records:
            return UpsertResult()

        data = normalize_ohlcv(records).unique(subset=OHLCV_KEY, keep="last")
        table = self.load_table()
        arrow_table = data.to_arrow().cast(table.schema().as_arrow())
        return table.upsert(arrow_table, join_cols=list(OHLCV_KEY))

    def get_trading_dates(self, symbol: str, start: date, end: date) -> set[date]:
        scan = self.load_table().scan(
            row_filter=And(
                EqualTo("symbol", symbol),
                GreaterThanOrEqual("datetime", start),
                LessThanOrEqual("datetime", end),
            ),
            selected_fields=("datetime",),
        )
        dates = set()
        with scan.to_arrow_batch_reader() as reader:
            for batch in reader:
                dates.update(batch.column(0).to_pylist())
        return dates
