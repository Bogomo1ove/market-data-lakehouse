"""Read-only freshness, Iceberg lineage and dbt build diagnostics."""

import argparse
import json
import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from pyiceberg.table import Table
from pyiceberg.table.snapshots import Snapshot

from app.common import config
from app.ingestion.pipeline import SYMBOLS
from app.processing.trading_calendar import completed_sessions
from app.storage.iceberg_client import create_catalog


def read_dates(table: Table, snapshot: Snapshot | None) -> dict[str, set[date]]:
    dates = {symbol: set() for symbol in SYMBOLS}
    if snapshot is None:
        return dates
    scan = table.scan(
        snapshot_id=snapshot.snapshot_id, selected_fields=("symbol", "datetime")
    )
    with scan.to_arrow_batch_reader() as reader:
        for batch in reader:
            for row in batch.to_pylist():
                if row["symbol"] in dates:
                    dates[row["symbol"]].add(row["datetime"])
    return dates


def freshness(layers: dict[str, dict[str, set[date]]], as_of: datetime) -> dict:
    if as_of.utcoffset() is None:
        raise ValueError("as_of must include a time zone")
    today = as_of.astimezone(ZoneInfo("America/New_York")).date()
    start = today - timedelta(days=14)
    for layer in layers.values():
        for dates in layer.values():
            start = min(start, min(dates, default=start))
    sessions = completed_sessions(start, today, as_of=as_of)
    lag = {day: index for index, day in enumerate(sorted(sessions, reverse=True))}
    result = {}
    for name, layer in layers.items():
        result[name] = {}
        for symbol, dates in layer.items():
            latest = max(dates & sessions, default=None)
            result[name][symbol] = {
                "last_session": latest.isoformat() if latest else None,
                "lag_sessions": lag.get(latest),
            }
    return {"expected_session": max(sessions).isoformat(), "layers": result}


def lineage(silver: Snapshot | None, gold: Snapshot | None) -> dict:
    summary = gold.summary if gold and gold.summary else {}
    source = summary.get("source_table")
    source_id = summary.get("source_snapshot_id")
    silver_id = str(silver.snapshot_id) if silver else None
    matches = None
    if source and source_id and silver_id:
        matches = source == config.ICEBERG_TABLE and source_id == silver_id
    return {
        "silver_table": config.ICEBERG_TABLE,
        "silver_snapshot_id": silver_id,
        "gold_table": config.GOLD_DAILY_RETURNS_TABLE,
        "gold_snapshot_id": str(gold.snapshot_id) if gold else None,
        "source_table": source,
        "source_snapshot_id": source_id,
        "matches_current_silver": matches,
    }


def dbt_build(path: Path) -> dict:
    try:
        artifact = json.loads(path.read_text(encoding="utf-8"))
        command = artifact["args"]["which"]
        if command != "build":
            return {"status": "not_build"}
        generated = datetime.fromisoformat(artifact["metadata"]["generated_at"])
        results = artifact["results"]
        if generated.utcoffset() is None or not isinstance(results, list):
            return {"status": "invalid"}
        statuses = {item["status"] for item in results}
    except FileNotFoundError:
        return {"status": "missing"}
    except OSError:
        return {"status": "unreadable"}
    except (ValueError, KeyError, TypeError):
        return {"status": "invalid"}

    if not statuses:
        status = "empty"
    elif statuses & {"fail", "error", "runtime error"}:
        status = "failed"
    elif statuses - {"success", "pass", "warn"}:
        status = "incomplete"
    elif "warn" in statuses:
        status = "warning"
    else:
        status = "success"
    return {"status": status, "generated_at": generated.astimezone(UTC).isoformat()}


def build_report(dbt_path: Path, *, as_of: datetime) -> dict:
    catalog = create_catalog()
    silver = catalog.load_table(config.ICEBERG_TABLE)
    gold = catalog.load_table(config.GOLD_DAILY_RETURNS_TABLE)
    silver_snapshot = silver.current_snapshot()
    gold_snapshot = gold.current_snapshot()
    layers = {
        "silver": read_dates(silver, silver_snapshot),
        "gold": read_dates(gold, gold_snapshot),
    }
    return {
        "as_of": as_of.isoformat(),
        **freshness(layers, as_of),
        "lineage": lineage(silver_snapshot, gold_snapshot),
        "dbt": dbt_build(dbt_path),
    }


def print_report(report: dict) -> None:
    print(f"Expected XNAS session: {report['expected_session']} ({report['as_of']})")
    print("Layer    Symbol   Last session   Lag (sessions)")
    for layer, symbols in report["layers"].items():
        for symbol, values in symbols.items():
            last = values["last_session"] or "missing"
            lag = values["lag_sessions"]
            print(f"{layer:<9}{symbol:<9}{last:<15}{lag if lag is not None else '-'}")
    match = report["lineage"]["matches_current_silver"]
    label = {True: "yes", False: "no", None: "unknown"}[match]
    print(f"Gold references current Silver snapshot: {label}")
    dbt = report["dbt"]
    print(f"dbt build: {dbt['status']} (generated: {dbt.get('generated_at', '-')})")


def main() -> None:
    target = Path(os.getenv("DBT_TARGET_PATH", config.BASE_DIR / "dbt" / "target"))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dbt-results", type=Path, default=target / "run_results.json")
    parser.add_argument(
        "--output",
        type=Path,
        default=config.BASE_DIR / "data" / "lakehouse_health.json",
    )
    args = parser.parse_args()
    if args.output.resolve() == args.dbt_results.resolve():
        parser.error("Report output must differ from dbt results")
    report = build_report(args.dbt_results, as_of=datetime.now(UTC))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print_report(report)
    print(f"Report: {args.output}")


if __name__ == "__main__":
    main()
