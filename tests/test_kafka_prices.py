from unittest.mock import Mock

import pytest

from app.storage.bronze import BronzeWriteError
from app.streaming import kafka_prices


def test_kafka_consumer_leaves_offset_uncommitted_when_storage_fails(monkeypatch):
    consumer = Mock()
    message = consumer.poll.return_value
    message.error.return_value = None
    monkeypatch.setattr(kafka_prices, "price_consumer", Mock(return_value=consumer))
    monkeypatch.setattr(kafka_prices, "BronzeStorage", Mock())
    monkeypatch.setattr(
        kafka_prices,
        "archive_price_message",
        Mock(side_effect=BronzeWriteError("storage failed")),
    )

    with pytest.raises(BronzeWriteError, match="storage failed"):
        kafka_prices.consume_prices(duration=1, max_messages=1)
    consumer.commit.assert_not_called()
    consumer.close.assert_called_once()
