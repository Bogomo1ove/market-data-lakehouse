import argparse
import json
import logging
from datetime import UTC, datetime
from math import isfinite
from time import monotonic
from urllib.parse import quote

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from app.common.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_BRONZE_GROUP,
    KAFKA_PRICE_TOPIC,
)
from app.common.logger import setup_logging
from app.storage.bronze import BronzeStorage, BronzeWriteError
from app.streaming.twelve_data import PriceEvent

logger = logging.getLogger(__name__)


def create_price_topic(bootstrap: str, topic: str) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    try:
        admin.create_topics(
            [NewTopic(topic, num_partitions=3, replication_factor=1)],
            operation_timeout=10,
            request_timeout=15,
        )[topic].result()
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def price_producer(bootstrap: str = KAFKA_BOOTSTRAP_SERVERS) -> Producer:
    return Producer(
        {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "partitioner": "murmur2_random",
            "message.timeout.ms": 10_000,
            "allow.auto.create.topics": False,
        }
    )


def publish_price(producer: Producer, event: PriceEvent, topic: str) -> None:
    delivery: list[KafkaError | None] = []
    producer.produce(
        topic,
        key=event.symbol.encode(),
        value=json.dumps(
            {
                "format_version": 1,
                "symbol": event.symbol,
                "event_time": event.event_time.isoformat(),
                "received_at": event.received_at.isoformat(),
                "message": event.message,
            }
        ).encode(),
        on_delivery=lambda error, _: delivery.append(error),
    )
    if producer.flush(11) or not delivery:
        raise TimeoutError("Kafka delivery was not confirmed")
    if delivery[0] is not None:
        raise KafkaException(delivery[0])


def price_consumer(bootstrap: str, group: str) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "allow.auto.create.topics": False,
            "socket.timeout.ms": 10_000,
        }
    )


def archive_price_message(bronze: BronzeStorage, message: Message) -> str:
    try:
        body = json.loads(message.value())
        symbol = body["symbol"]
        raw = body["message"]
        event_time = datetime.fromisoformat(body["event_time"])
        received_at = datetime.fromisoformat(body["received_at"])
        if (
            body["format_version"] != 1
            or not isinstance(symbol, str)
            or not symbol
            or message.key() != symbol.encode()
            or not isinstance(raw, str)
            or event_time.utcoffset() is None
            or received_at.utcoffset() is None
        ):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise ValueError(
            f"Invalid price event: topic={message.topic()} "
            f"partition={message.partition()} offset={message.offset()}"
        ) from None

    topic = quote(message.topic(), safe="")
    key = (
        f"bronze/twelve_data/quotes/price/kafka/topic={topic}/"
        f"partition={message.partition()}/offset={message.offset()}.json.gz"
    )
    return bronze.save_price_event(
        symbol=symbol,
        event_time=event_time.astimezone(UTC),
        received_at=received_at.astimezone(UTC),
        message=raw,
        key=key,
    )


def consume_prices(
    *,
    bootstrap: str = KAFKA_BOOTSTRAP_SERVERS,
    topic: str = KAFKA_PRICE_TOPIC,
    group: str = KAFKA_BRONZE_GROUP,
    duration: float,
    max_messages: int,
) -> int:
    if not isfinite(duration) or duration <= 0 or max_messages < 1:
        raise ValueError("Provide positive duration and message limit")
    bronze = BronzeStorage()
    consumer = price_consumer(bootstrap, group)
    deadline = monotonic() + duration
    archived = 0
    try:
        consumer.subscribe([topic])
        while archived < max_messages and (remaining := deadline - monotonic()) > 0:
            message = consumer.poll(min(1.0, remaining))
            if message is None:
                continue
            if message.error() is not None:
                raise KafkaException(message.error())
            archive_price_message(bronze, message)
            committed = consumer.commit(message=message, asynchronous=False)
            if not committed:
                raise KafkaException("Kafka did not confirm the archived offset")
            for partition in committed:
                if partition.error is not None:
                    raise KafkaException(partition.error)
            archived += 1
    finally:
        consumer.close()
    return archived


def main() -> None:
    parser = argparse.ArgumentParser(description="Manage Kafka price intake for Bronze")
    subcommands = parser.add_subparsers(dest="command", required=True)
    subcommands.add_parser("init", help="Create the configured price topic")
    consume = subcommands.add_parser("consume", help="Archive prices from Kafka")
    consume.add_argument("--seconds", type=float, default=60)
    consume.add_argument("--max-messages", type=int, default=100)
    args = parser.parse_args()
    setup_logging()
    try:
        if args.command == "init":
            create_price_topic(KAFKA_BOOTSTRAP_SERVERS, KAFKA_PRICE_TOPIC)
            logger.info("Kafka topic ready: %s", KAFKA_PRICE_TOPIC)
        else:
            count = consume_prices(
                duration=args.seconds, max_messages=args.max_messages
            )
            logger.info("Kafka Bronze consumer complete: archived=%d", count)
    except (KafkaException, BronzeWriteError, ValueError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
