import argparse

from pyiceberg.table import UpsertResult

from app.ingestion.historical_loader import records_from_archive
from app.storage.bronze import BronzeStorage
from app.storage.iceberg_client import IcebergStorage


def replay_bronze(key: str, table: str) -> UpsertResult:
    request, response = BronzeStorage().load(key)
    records = records_from_archive(request, response)
    if not records:
        return UpsertResult()
    return IcebergStorage(table).upsert(records)


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay a Bronze object into Iceberg")
    parser.add_argument("--key", required=True, help="Bronze object key in S3_BUCKET")
    parser.add_argument("--table", required=True, help="Existing target Iceberg table")
    args = parser.parse_args()

    result = replay_bronze(args.key, args.table)
    print(f"inserted={result.rows_inserted} updated={result.rows_updated}")


if __name__ == "__main__":
    main()
