import argparse
import logging
from contextlib import closing
from itertools import islice

from confluent_kafka import KafkaException

from app.common.config import KAFKA_PRICE_TOPIC
from app.common.logger import setup_logging
from app.storage.bronze import BronzeStorage
from app.streaming.kafka_prices import price_producer, publish_price
from app.streaming.twelve_data import PriceStreamError, price_events

logger = logging.getLogger(__name__)


def collect_price_events(
    symbol: str,
    *,
    duration: float,
    max_events: int,
    max_reconnects: int,
    sink: str = "bronze",
    topic: str = KAFKA_PRICE_TOPIC,
) -> int:
    if max_events < 1:
        raise ValueError("max_events must be positive")
    if sink not in {"bronze", "kafka"}:
        raise ValueError("Use sink bronze or kafka")
    producer = price_producer() if sink == "kafka" else None
    bronze = BronzeStorage() if sink == "bronze" else None
    delivered = 0
    with closing(
        price_events(symbol, duration=duration, max_reconnects=max_reconnects)
    ) as events:
        for event in islice(events, max_events):
            if producer is not None:
                publish_price(producer, event, topic)
            elif bronze is not None:
                bronze.save_price_event(
                    symbol=event.symbol,
                    event_time=event.event_time,
                    received_at=event.received_at,
                    message=event.message,
                )
            delivered += 1
    return delivered


def main() -> None:
    parser = argparse.ArgumentParser(description="Archive Twelve Data price events")
    parser.add_argument("--symbol", default="AAPL")
    parser.add_argument("--seconds", type=float, default=60)
    parser.add_argument("--max-events", type=int, default=10)
    parser.add_argument("--max-reconnects", type=int, default=3)
    parser.add_argument("--sink", choices=("bronze", "kafka"), default="bronze")
    args = parser.parse_args()
    setup_logging()
    try:
        count = collect_price_events(
            args.symbol,
            duration=args.seconds,
            max_events=args.max_events,
            max_reconnects=args.max_reconnects,
            sink=args.sink,
        )
    except (PriceStreamError, OSError, KafkaException, ValueError) as exc:
        parser.exit(1, f"{exc}\n")
    logger.info(
        "Price collection complete: symbol=%s sink=%s delivered=%d",
        args.symbol,
        args.sink,
        count,
    )


if __name__ == "__main__":
    main()
