import gzip
import json
from contextlib import closing
from threading import Thread
from time import monotonic
from unittest.mock import Mock
from uuid import uuid4

import pytest
from confluent_kafka import TopicPartition
from websockets.sync.server import serve

from app.common.config import KAFKA_BOOTSTRAP_SERVERS
from app.storage.bronze import BronzeStorage
from app.storage.s3_client import S3Storage
from app.streaming import kafka_prices, twelve_data
from app.streaming.collect_prices import collect_price_events


@pytest.mark.integration
@pytest.mark.kafka
def test_websocket_kafka_bronze_survives_close_before_commit(monkeypatch):
    bootstrap = KAFKA_BOOTSTRAP_SERVERS
    topic = f"market.prices.test.{uuid4().hex}"
    group = f"bronze-test-{uuid4().hex}"
    kafka_prices.create_price_topic(bootstrap, topic)
    raw = '{"event":"price","symbol":"AAPL","timestamp":1797521400,"price":110.25}'

    def handler(socket):
        assert json.loads(socket.recv(timeout=3)) == {
            "action": "subscribe",
            "params": {"symbols": "AAPL"},
        }
        socket.send(
            json.dumps(
                {
                    "event": "subscribe-status",
                    "status": "ok",
                    "success": [{"symbol": "AAPL"}],
                }
            )
        )
        socket.send(raw)

    with serve(handler, "127.0.0.1", 0) as server:
        port = server.socket.getsockname()[1]
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        monkeypatch.setattr(twelve_data, "PRICE_URL", f"ws://127.0.0.1:{port}")
        assert (
            collect_price_events(
                "AAPL",
                duration=10,
                max_events=1,
                max_reconnects=0,
                sink="kafka",
                topic=topic,
            )
            == 1
        )
    thread.join(timeout=2)

    with closing(kafka_prices.price_consumer(bootstrap, group)) as interrupted:
        interrupted.subscribe([topic])
        end = monotonic() + 20
        message = None
        while message is None and monotonic() < end:
            message = interrupted.poll(1)
        assert message is not None and message.error() is None
        assert message.key() == b"AAPL"
        key = kafka_prices.archive_price_message(BronzeStorage(), message)
        partition, offset = message.partition(), message.offset()
        # Close with auto-commit disabled, exactly at the write/commit boundary.

    storage = S3Storage()
    with storage.download_object(key) as obj:
        initial_bytes = obj.read()
    archive = json.loads(gzip.decompress(initial_bytes))
    assert archive["message"] == raw
    assert archive["symbol"] == "AAPL"

    replay = Mock(wraps=kafka_prices.archive_price_message)
    monkeypatch.setattr(kafka_prices, "archive_price_message", replay)
    assert (
        kafka_prices.consume_prices(
            bootstrap=bootstrap,
            topic=topic,
            group=group,
            duration=20,
            max_messages=1,
        )
        == 1
    )
    replay.assert_called_once()
    same_message = replay.call_args.args[1]
    assert (same_message.partition(), same_message.offset()) == (partition, offset)
    with storage.download_object(key) as obj:
        assert obj.read() == initial_bytes
    objects = storage.client.list_objects_v2(
        Bucket=storage.bucket,
        Prefix=f"bronze/twelve_data/quotes/price/kafka/topic={topic}/",
    )
    assert [obj["Key"] for obj in objects["Contents"]] == [key]
    with closing(kafka_prices.price_consumer(bootstrap, group)) as confirmed:
        [position] = confirmed.committed([TopicPartition(topic, partition)], timeout=10)
    assert position.offset == offset + 1
