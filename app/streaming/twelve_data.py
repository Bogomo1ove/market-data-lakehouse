import json
import logging
import re
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from math import isfinite
from time import monotonic, sleep

from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidStatus
from websockets.sync.client import ClientConnection, connect

from app.common import config

logger = logging.getLogger(__name__)
PRICE_URL = "wss://ws.twelvedata.com/v1/quotes/price"
HEARTBEAT_INTERVAL = 10
SUBSCRIPTION_TIMEOUT = 8
OPEN_TIMEOUT = 15


class PriceStreamError(RuntimeError):
    """The provider rejected the subscription or reconnects were exhausted."""


@dataclass(frozen=True)
class PriceEvent:
    symbol: str
    event_time: datetime
    received_at: datetime
    message: str


def _price_event(
    payload: dict, symbol: str, received_at: datetime, message: str
) -> PriceEvent | None:
    if payload.get("symbol") != symbol:
        return None
    price, stamp = payload.get("price"), payload.get("timestamp")
    try:
        if (
            type(price) not in (float, int)
            or not isfinite(price)
            or price <= 0
            or type(stamp) is not int
        ):
            raise ValueError
        event_time = datetime.fromtimestamp(stamp, UTC)
    except (ValueError, OverflowError, OSError):
        logger.warning("Skipped malformed price event: symbol=%s", symbol)
        return None
    return PriceEvent(symbol, event_time, received_at, message)


def _receive_prices(
    socket: ClientConnection, symbol: str, deadline: float
) -> Iterator[PriceEvent]:
    heartbeat = json.dumps({"action": "heartbeat"})
    subscription_deadline = monotonic() + SUBSCRIPTION_TIMEOUT
    heartbeat_at = monotonic() + HEARTBEAT_INTERVAL
    subscribed = False
    while (now := monotonic()) < deadline:
        if not subscribed and now >= subscription_deadline:
            raise TimeoutError("No subscription acknowledgement")
        if now >= heartbeat_at:
            socket.send(heartbeat)
            heartbeat_at = now + HEARTBEAT_INTERVAL
        next_check = min(deadline, heartbeat_at)
        if not subscribed:
            next_check = min(next_check, subscription_deadline)
        try:
            message = socket.recv(timeout=next_check - now, decode=True)
        except TimeoutError:
            continue
        received_at = datetime.now(UTC)
        try:
            payload = json.loads(message)
        except (json.JSONDecodeError, UnicodeDecodeError):
            logger.warning("Skipped malformed WebSocket JSON")
            continue
        if not isinstance(payload, dict):
            continue
        event = payload.get("event")
        if event == "subscribe-status":
            successes = payload.get("success")
            subscribed = (
                payload.get("status") == "ok"
                and isinstance(successes, list)
                and any(
                    isinstance(item, dict) and item.get("symbol") == symbol
                    for item in successes
                )
            )
            if not subscribed:
                raise PriceStreamError(f"Subscription refused: symbol={symbol}")
            logger.info("WebSocket subscribed: symbol=%s", symbol)
        elif payload.get("status") == "error":
            raise PriceStreamError(f"WebSocket error from provider: symbol={symbol}")
        elif event == "price" and subscribed:
            price = _price_event(payload, symbol, received_at, message)
            if price is not None:
                yield price
    if not subscribed:
        raise PriceStreamError(f"No subscription acknowledgement: symbol={symbol}")


def price_events(
    symbol: str, *, duration: float, max_reconnects: int = 3
) -> Iterator[PriceEvent]:
    """Yield price events until the deadline, resubscribing after a disconnect."""
    if not config.API_KEY:
        raise PriceStreamError("Set API_KEY to connect to Twelve Data")
    symbol = symbol.strip().upper()
    if not re.fullmatch(r"[A-Z][A-Z0-9.-]{0,15}", symbol):
        raise ValueError("Provide one US equity symbol such as AAPL")
    if not isfinite(duration) or duration <= 0 or max_reconnects < 0:
        raise ValueError("Duration must be positive and reconnects nonnegative")

    deadline = monotonic() + duration
    subscribe = json.dumps({"action": "subscribe", "params": {"symbols": symbol}})
    for attempt in range(max_reconnects + 1):
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise PriceStreamError(f"Reconnect deadline reached: symbol={symbol}")
        try:
            with connect(
                PRICE_URL,
                additional_headers={"X-TD-APIKEY": config.API_KEY},
                open_timeout=min(remaining, OPEN_TIMEOUT),
                close_timeout=2,
            ) as socket:
                socket.send(subscribe)
                yield from _receive_prices(socket, symbol, deadline)
                return
        except InvalidStatus as exc:
            status = exc.response.status_code
            if status < 500:
                raise PriceStreamError(
                    f"WebSocket handshake refused: HTTP {status}"
                ) from None
            reason = f"HTTP {status}"
        except (ConnectionClosed, InvalidHandshake, OSError) as exc:
            reason = type(exc).__name__
        if attempt == max_reconnects:
            raise PriceStreamError(
                f"Reconnects exhausted: symbol={symbol}, reason={reason}"
            )
        logger.warning(
            "WebSocket disconnected: symbol=%s reason=%s reconnect=%d/%d",
            symbol,
            reason,
            attempt + 1,
            max_reconnects,
        )
        sleep(min(2**attempt, 8, max(0, deadline - monotonic())))
