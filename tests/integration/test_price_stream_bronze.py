import gzip
import json
import logging
from datetime import UTC, datetime
from threading import Thread

import pytest
from websockets.sync.server import serve

from app.storage.s3_client import S3Storage
from app.streaming import twelve_data
from app.streaming.collect_prices import collect_price_events


@pytest.mark.integration
def test_price_stream_heartbeats_resubscribes_and_archives(monkeypatch, caplog):
    observed = []
    timestamp = int(datetime(2026, 12, 16, 15, 30, tzinfo=UTC).timestamp())
    raw_messages = [
        '{ "event": "price", "symbol": "AAPL", '
        f'"timestamp": {timestamp + i}, "price": 110.25 }}'
        for i in range(2)
    ]

    def handler(socket):
        index = len(observed)
        observed.append(json.loads(socket.recv(timeout=2)))
        socket.send(
            json.dumps(
                {
                    "event": "subscribe-status",
                    "status": "ok",
                    "success": [{"symbol": "AAPL"}],
                }
            )
        )
        assert json.loads(socket.recv(timeout=2)) == {"action": "heartbeat"}
        socket.send(raw_messages[index])
        if index == 0:
            socket.close(code=1012, reason="test reconnect")

    with serve(handler, "127.0.0.1", 0) as server:
        port = server.socket.getsockname()[1]
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        monkeypatch.setattr(twelve_data, "PRICE_URL", f"ws://127.0.0.1:{port}")
        monkeypatch.setattr(twelve_data, "HEARTBEAT_INTERVAL", 0.05)
        monkeypatch.setattr(twelve_data, "sleep", lambda _: None)
        with caplog.at_level(logging.INFO, logger="app.storage.bronze"):
            assert (
                collect_price_events("AAPL", duration=6, max_events=2, max_reconnects=1)
                == 2
            )
    thread.join(timeout=2)

    assert observed == [{"action": "subscribe", "params": {"symbols": "AAPL"}}] * 2
    keys = [
        record.args[0]
        for record in caplog.records
        if record.msg == "Bronze price event archived: key=%s"
    ]
    assert len(set(keys)) == 2
    storage = S3Storage()
    for index, key in enumerate(keys):
        assert key.startswith("bronze/twelve_data/quotes/price/received_date=")
        with storage.download_object(key) as saved:
            archive = json.loads(gzip.decompress(saved.read()))
        assert archive["message"] == raw_messages[index]
        assert (
            archive["event_time"]
            == datetime.fromtimestamp(timestamp + index, UTC).isoformat()
        )
        assert datetime.fromisoformat(archive["received_at"]).utcoffset() is not None
