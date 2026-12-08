"""Optional live reference prices from Kraken's public WebSocket API (v2).

Enabled only when MARKETSTREAM_LIVE_FEED=kraken. One background task keeps a
single upstream connection, subscribes to the public ``ticker`` channel and
caches the latest trade price per symbol. The order book shown to clients is
still synthetic; only the reference price is live.

``KrakenVendor`` plugs into ``SourceRouter`` as the primary source. When the
upstream connection is down, silent or has no usable price, ``read`` raises
``FeedUnavailable`` and the router fails over to the simulator.

No API key is used; this is public market data shown for demonstration only.
"""
from __future__ import annotations

import asyncio
import json
import math
import random
import time
from typing import Any, Awaitable, Callable

from backend.sources import FeedUnavailable

KRAKEN_WS_URL = "wss://ws.kraken.com/v2"
# MarketStream symbol -> Kraken v2 symbol
KRAKEN_SYMBOLS = {"BTC-USD": "BTC/USD", "ETH-USD": "ETH/USD", "SOL-USD": "SOL/USD"}
_FROM_KRAKEN = {v: k for k, v in KRAKEN_SYMBOLS.items()}

SILENCE_LIMIT_S = 15.0     # no upstream message at all (Kraken heartbeats ~1/s)
PRICE_MAX_AGE_S = 300.0    # last trade price older than this is not shown as live
MAX_BACKOFF_S = 30.0


def parse_message(raw: str | bytes) -> list[tuple[str, float]]:
    """Return [(marketstream_symbol, price)] from one Kraken v2 message.

    Heartbeats, status messages, subscription acks and malformed or
    implausible values return an empty list instead of raising.
    """
    try:
        message = json.loads(raw)
    except (TypeError, ValueError):
        return []
    if not isinstance(message, dict) or message.get("channel") != "ticker":
        return []
    if message.get("type") not in ("snapshot", "update"):
        return []
    data = message.get("data")
    if not isinstance(data, list):
        return []
    prices: list[tuple[str, float]] = []
    for item in data:
        if not isinstance(item, dict):
            continue
        symbol = _FROM_KRAKEN.get(item.get("symbol"))
        price = _positive_float(item.get("last"))
        if price is None:  # fall back to the bid/ask midpoint
            bid, ask = _positive_float(item.get("bid")), _positive_float(item.get("ask"))
            price = (bid + ask) / 2 if bid is not None and ask is not None and ask >= bid else None
        if symbol is not None and price is not None:
            prices.append((symbol, price))
    return prices


def _positive_float(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        number = float(value)
    except (ValueError, OverflowError):
        return None
    return number if math.isfinite(number) and number > 0 else None


class KrakenFeed:
    """Latest-price cache fed by one reconnecting upstream WebSocket."""

    def __init__(self, url: str = KRAKEN_WS_URL,
                 connect: Callable[[str], Awaitable[Any]] | None = None,
                 clock: Callable[[], float] = time.monotonic,
                 silence_limit_s: float = SILENCE_LIMIT_S,
                 price_max_age_s: float = PRICE_MAX_AGE_S):
        self.url = url
        self._connect = connect
        self.clock = clock
        self.silence_limit_s = silence_limit_s
        self.price_max_age_s = price_max_age_s
        self.prices: dict[str, tuple[float, float]] = {}  # symbol -> (price, seen_at)
        self.last_message_at: float | None = None
        self.connected = False
        self.connections = 0
        self.reconnects = 0
        self.messages = 0
        self._task: asyncio.Task | None = None

    # ----- cache -------------------------------------------------------------
    def handle(self, raw: str | bytes) -> int:
        now = self.clock()
        self.last_message_at = now
        self.messages += 1
        updates = parse_message(raw)
        for symbol, price in updates:
            self.prices[symbol] = (price, now)
        return len(updates)

    def latest(self, symbol: str) -> float | None:
        """Return a live price only if the connection and the price are fresh."""
        now = self.clock()
        if not self.connected or self.last_message_at is None:
            return None
        if now - self.last_message_at > self.silence_limit_s:
            return None
        entry = self.prices.get(symbol)
        if entry is None or now - entry[1] > self.price_max_age_s:
            return None
        return entry[0]

    def status(self) -> dict:
        now = self.clock()
        age = None if self.last_message_at is None else round(now - self.last_message_at, 3)
        return {"enabled": True, "provider": "kraken", "connected": self.connected,
                "last_message_age_s": age, "connections": self.connections,
                "reconnects": self.reconnects, "messages": self.messages,
                "symbols_with_price": sorted(self.prices)}

    # ----- connection loop ---------------------------------------------------
    async def _open(self):
        if self._connect is not None:
            return await self._connect(self.url)
        import websockets  # installed with uvicorn[standard]
        return await websockets.connect(self.url, open_timeout=15, ping_interval=20,
                                        max_size=2**20)

    async def run_once(self) -> None:
        """Connect, subscribe and consume until the connection drops."""
        ws = await self._open()
        try:
            await ws.send(json.dumps({"method": "subscribe", "params": {
                "channel": "ticker", "symbol": list(KRAKEN_SYMBOLS.values())}}))
            self.connected = True
            self.connections += 1
            while True:
                raw = await asyncio.wait_for(ws.recv(), timeout=self.silence_limit_s)
                self.handle(raw)
        finally:
            self.connected = False
            try:
                await ws.close()
            except Exception:  # noqa: BLE001
                pass

    async def run_forever(self, sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
                          max_attempts: int | None = None) -> None:
        failures = 0   # consecutive failed sessions, drives the backoff
        tries = 0      # total sessions, only bounded in tests
        while max_attempts is None or tries < max_attempts:
            tries += 1
            messages_before = self.messages
            try:
                await self.run_once()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - network errors, timeouts, closes
                pass
            # A session that delivered data resets the backoff; a dead one grows it.
            failures = 1 if self.messages > messages_before else failures + 1
            self.reconnects += 1
            attempt = failures
            delay = min(MAX_BACKOFF_S, 2 ** min(attempt, 5)) * random.uniform(0.5, 1.0)
            await sleep(delay)

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.get_running_loop().create_task(self.run_forever())

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
            self._task = None
        self.connected = False


class KrakenVendor:
    """Primary source for SourceRouter backed by the shared KrakenFeed cache."""

    name = "KRAKEN"

    def __init__(self, feed: KrakenFeed):
        self.feed = feed
        self._sequence = 0

    def read(self, symbol: str, reference_price: float) -> dict:
        price = self.feed.latest(symbol)
        if price is None:
            raise FeedUnavailable(self.name)
        self._sequence += 1
        return {"symbol": symbol, "price": price, "seq": self._sequence}
