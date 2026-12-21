import logging
from contextlib import contextmanager
from dataclasses import dataclass, field
from time import perf_counter
from uuid import uuid4

from app.common.logger import log_event
from app.processing.ohlcv import OHLCVQualityError

logger = logging.getLogger(__name__)


@dataclass
class Batch:
    symbol: str
    mode: str | None = None
    received: int = 0
    inserted: int = 0
    updated: int = 0
    error: str | None = None


@dataclass
class PipelineMetrics:
    backend: str
    interval: str
    airflow_run_id: str | None
    run_id: str = field(default_factory=lambda: uuid4().hex)
    batches: list[Batch] = field(default_factory=list)

    def emit(self, event: str, **fields) -> None:
        log_event(
            logger,
            event,
            run_id=self.run_id,
            airflow_run_id=self.airflow_run_id,
            backend=self.backend,
            interval=self.interval,
            **fields,
        )

    def counts(self, batches: list[Batch]) -> dict:
        iceberg = self.backend == "iceberg"
        return {
            "rows_received": sum(b.received for b in batches),
            "rows_processed": sum(b.received for b in batches if not b.error),
            "rows_inserted": sum(b.inserted for b in batches) if iceberg else None,
            "rows_updated": sum(b.updated for b in batches) if iceberg else None,
        }

    @contextmanager
    def track_symbol(self, symbol: str):
        start = perf_counter()
        batch = Batch(symbol)
        self.batches.append(batch)
        try:
            yield batch
        except BaseException as exc:
            batch.error = type(exc).__name__
            raise
        finally:
            self.emit(
                "symbol_finished",
                symbol=symbol,
                mode=batch.mode,
                status="failed" if batch.error else "success",
                error_type=batch.error,
                duration_ms=round((perf_counter() - start) * 1000, 2),
                level=logging.ERROR if batch.error else logging.INFO,
                **self.counts([batch]),
            )

    @contextmanager
    def track_run(self, symbols: list[str]):
        start = perf_counter()
        self.emit("pipeline_started", symbols=symbols)
        fatal = None
        try:
            yield
        except BaseException as exc:
            fatal = type(exc).__name__
            raise
        finally:
            failed = [b.symbol for b in self.batches if b.error]
            successful = [b.symbol for b in self.batches if not b.error]
            status = "success"
            if fatal or failed:
                status = "partial_failure" if successful and not fatal else "failed"
            self.emit(
                "pipeline_finished",
                status=status,
                successful_symbols=successful,
                failed_symbols=failed,
                symbols_failed=len(failed),
                symbols_succeeded=len(successful),
                fatal_error_type=fatal,
                quality_rejections=sum(
                    b.error == OHLCVQualityError.__name__ for b in self.batches
                ),
                symbols_unprocessed=len(symbols) - len(self.batches),
                duration_ms=round((perf_counter() - start) * 1000, 2),
                level=logging.ERROR if fatal or failed else logging.INFO,
                **self.counts(self.batches),
            )
