import gzip
import os
import sys
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen

import duckdb

EXTENSIONS = ("httpfs", "avro", "iceberg")


def main() -> None:
    directory = Path(
        os.environ.get("DBT_EXTENSION_DIR", str(Path(sys.prefix) / "duckdb-extensions"))
    ).resolve()
    with duckdb.connect(config={"extension_directory": str(directory)}) as connection:
        version = connection.execute("SELECT version()").fetchone()[0]
        platform = connection.execute("PRAGMA platform").fetchone()[0]
        destination = directory / version / platform
        destination.mkdir(parents=True, exist_ok=True)
        for extension in EXTENSIONS:
            url = (
                f"https://extensions.duckdb.org/{version}/{platform}/"
                f"{extension}.duckdb_extension.gz"
            )
            request = Request(url, headers={"User-Agent": "market-data-lakehouse/1.0"})
            for attempt in range(3):
                try:
                    with urlopen(request, timeout=120) as response:
                        payload = gzip.decompress(response.read())
                    break
                except (URLError, TimeoutError):
                    if attempt == 2:
                        raise
                    time.sleep(2**attempt)
            (destination / f"{extension}.duckdb_extension").write_bytes(payload)
            print(f"Downloaded official DuckDB extension: {extension}", flush=True)

        # LOAD verifies the official signature; unsigned extensions remain disabled.
        for extension in EXTENSIONS:
            connection.execute(f"LOAD {extension}")
            print(f"Loaded and verified DuckDB extension: {extension}", flush=True)


if __name__ == "__main__":
    main()
