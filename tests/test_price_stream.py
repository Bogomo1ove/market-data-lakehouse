import json
from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest

from app.streaming import twelve_data


def test_denied_subscription_is_not_retried(monkeypatch):
    connection = MagicMock()
    socket = connection.return_value.__enter__.return_value
    socket.recv.return_value = json.dumps(
        {
            "event": "subscribe-status",
            "status": "ok",
            "success": [],
            "fails": [{"symbol": "AAPL"}],
        }
    )
    monkeypatch.setattr(twelve_data, "connect", connection)

    with pytest.raises(twelve_data.PriceStreamError, match="Subscription refused"):
        list(twelve_data.price_events("AAPL", duration=1))

    connection.assert_called_once()
    connection.return_value.__exit__.assert_called_once()


def test_malformed_timestamp_is_not_archived(caplog):
    event = twelve_data._price_event(
        {"symbol": "AAPL", "timestamp": "bad-timestamp", "price": 100.25},
        "AAPL",
        datetime.now(UTC),
        "{}",
    )
    assert event is None
    assert "Skipped malformed price event" in caplog.text
