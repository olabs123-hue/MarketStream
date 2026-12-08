"""Offline tests for the optional Kraken live price feed (no network needed)."""
import asyncio
import json

import pytest

from backend.hub import MarketHub
from backend.live_feed import KrakenFeed, KrakenVendor, parse_message
from backend.sources import FeedUnavailable, SimulatedVendor, SourceRouter, normalize


def ticker(kind="update", **items):
    data = [{"symbol": sym, **fields} for sym, fields in items.items()]
    return json.dumps({"channel": "ticker", "type": kind, "data": data})


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def live_feed(clock, **prices):
    feed = KrakenFeed(clock=clock)
    feed.connected = True
    feed.handle(ticker("snapshot", **{k: {"last": v} for k, v in prices.items()}))
    return feed


# ----- message parsing ---------------------------------------------------------
def test_parses_snapshot_and_update_messages():
    raw = ticker("snapshot", **{"BTC/USD": {"last": 97123.4, "bid": 97120, "ask": 97125},
                                "SOL/USD": {"last": "231.15"}})
    assert parse_message(raw) == [("BTC-USD", 97123.4), ("SOL-USD", 231.15)]
    assert parse_message(ticker(**{"ETH/USD": {"last": 3812.5}})) == [("ETH-USD", 3812.5)]


def test_falls_back_to_bid_ask_midpoint_without_last():
    assert parse_message(ticker(**{"ETH/USD": {"bid": 100, "ask": 102}})) == [("ETH-USD", 101.0)]
    assert parse_message(ticker(**{"ETH/USD": {"bid": 103, "ask": 102}})) == []  # crossed


@pytest.mark.parametrize("raw", [
    json.dumps({"channel": "heartbeat"}),
    json.dumps({"channel": "status", "data": [{"system": "online"}]}),
    json.dumps({"method": "subscribe", "success": True, "result": {"channel": "ticker"}}),
    "not json",
    json.dumps([1, 2, 3]),
    json.dumps({"channel": "ticker", "type": "update", "data": "oops"}),
    ticker(**{"DOGE/USD": {"last": 0.4}}),             # unsupported symbol
    ticker(**{"BTC/USD": {"last": -5}}),                # non-positive
    ticker(**{"BTC/USD": {"last": "nan"}}),             # not finite
    ticker(**{"BTC/USD": {"last": True}}),              # bool is not a price
])
def test_ignores_non_price_and_invalid_messages(raw):
    assert parse_message(raw) == []


# ----- freshness rules -----------------------------------------------------------
def test_latest_requires_connection_recent_message_and_recent_price():
    clock = Clock()
    feed = live_feed(clock, **{"BTC/USD": 97000.0})
    assert feed.latest("BTC-USD") == 97000.0
    assert feed.latest("ETH-USD") is None                  # never priced

    clock.now += feed.silence_limit_s + 1                  # upstream went silent
    assert feed.latest("BTC-USD") is None

    feed.handle(json.dumps({"channel": "heartbeat"}))      # heartbeat revives connection
    assert feed.latest("BTC-USD") == 97000.0

    clock.now += feed.price_max_age_s                      # price itself too old
    feed.handle(json.dumps({"channel": "heartbeat"}))
    assert feed.latest("BTC-USD") is None

    feed.connected = False
    assert feed.latest("BTC-USD") is None


def test_vendor_reads_live_price_with_increasing_sequence():
    feed = live_feed(Clock(), **{"BTC/USD": 97000.0})
    vendor = KrakenVendor(feed)
    first, second = vendor.read("BTC-USD", 1.0), vendor.read("BTC-USD", 1.0)
    assert normalize("KRAKEN", first, "BTC-USD") == (97000.0, 1)
    assert normalize("KRAKEN", second, "BTC-USD") == (97000.0, 2)  # unchanged price is not a duplicate
    with pytest.raises(FeedUnavailable):
        vendor.read("ETH-USD", 1.0)


# ----- router behaviour with a live primary ------------------------------------
def test_router_fails_over_to_simulator_and_returns_when_live_recovers():
    clock = Clock()
    feed = live_feed(clock, **{"BTC/USD": 97000.0})
    router = SourceRouter("BTC-USD", KrakenVendor(feed), SimulatedVendor("SIM-A"),
                          prefer_primary=True)
    assert router.next(68420.0).source == "KRAKEN"

    feed.connected = False                                 # upstream drops
    backup = router.next(97010.0)
    assert backup.source == "SIM-A" and backup.failover and backup.price == 97010.0

    feed.connected = True                                  # upstream back
    feed.handle(ticker(**{"BTC/USD": {"last": 97050.0}}))
    recovered = router.next(97011.0)
    assert recovered.source == "KRAKEN" and recovered.price == 97050.0
    assert router.failovers == 2


def test_hub_continues_simulation_from_last_live_price():
    async def scenario():
        clock = Clock()
        feed = live_feed(clock, **{"BTC/USD": 97000.0})
        router = SourceRouter("BTC-USD", KrakenVendor(feed), SimulatedVendor("SIM-A"),
                              prefer_primary=True)
        hub = MarketHub({"BTC-USD": 68420.0},
                        lambda symbol, price, seq: {"symbol": symbol, "price": price, "sequence": seq},
                        interval=0.01, source_factory=lambda symbol: router)
        queue = hub.subscribe("BTC-USD")
        live = await asyncio.wait_for(queue.get(), 1)
        feed.connected = False
        while True:
            tick = await asyncio.wait_for(queue.get(), 1)
            if tick["source"] == "SIM-A":
                break
        hub.unsubscribe("BTC-USD", queue)
        await hub.close()
        return live, tick

    live, simulated = asyncio.run(scenario())
    assert live["source"] == "KRAKEN" and live["live_price"] is True
    assert live["price"] == 97000.0
    assert simulated["live_price"] is False
    assert live["change_pct"] == 0.0 and live["change_basis"] == "session_open"
    assert simulated["change_basis"] == "session_open"
    assert abs(simulated["price"] / 97000.0 - 1) < 0.02   # no jump back to the 68,420 mock


# ----- connection loop -----------------------------------------------------------
class FakeSocket:
    def __init__(self, messages, fail_after=True):
        self.messages = list(messages)
        self.sent = []
        self.closed = False
        self.fail_after = fail_after

    async def send(self, text):
        self.sent.append(json.loads(text))

    async def recv(self):
        if self.messages:
            return self.messages.pop(0)
        raise ConnectionError("upstream closed")

    async def close(self):
        self.closed = True


def test_run_once_subscribes_caches_prices_and_marks_disconnect():
    socket = FakeSocket([json.dumps({"method": "subscribe", "success": True}),
                         ticker("snapshot", **{"ETH/USD": {"last": 3800.0}})])

    async def connect(url):
        assert url == "wss://ws.kraken.com/v2"
        return socket

    feed = KrakenFeed(connect=connect)
    with pytest.raises(ConnectionError):
        asyncio.run(feed.run_once())
    assert socket.sent == [{"method": "subscribe", "params": {
        "channel": "ticker", "symbol": ["BTC/USD", "ETH/USD", "SOL/USD"]}}]
    assert feed.prices["ETH-USD"][0] == 3800.0
    assert feed.connections == 1 and feed.messages == 2
    assert feed.connected is False and socket.closed


def test_run_forever_reconnects_with_bounded_backoff():
    attempts, delays = [], []

    async def connect(url):
        attempts.append(url)
        if len(attempts) < 3:
            raise OSError("network down")
        return FakeSocket([ticker(**{"BTC/USD": {"last": 97000.0}})])

    async def fake_sleep(delay):
        delays.append(delay)

    feed = KrakenFeed(connect=connect)
    asyncio.run(feed.run_forever(sleep=fake_sleep, max_attempts=4))
    assert len(attempts) >= 3
    assert feed.reconnects == len(delays) and all(0 < d <= 30 for d in delays)
    assert 1 <= delays[0] <= 2 and 2 <= delays[1] <= 4   # grows while the network is down
    assert delays[2] <= 2                                 # resets after a session with data
    assert feed.prices["BTC-USD"][0] == 97000.0


# ----- app wiring (needs FastAPI, as in CI) ------------------------------------
def test_app_uses_kraken_primary_only_when_enabled(monkeypatch):
    pytest.importorskip("fastapi")
    import backend.app as app_module

    assert app_module.live_feed is None or app_module.LIVE_FEED == "kraken"
    monkeypatch.setattr(app_module, "live_feed", None)
    assert app_module.feed_mode() == "simulation"
    assert app_module.health() == {"status": "ok", "mode": "simulation"}
    assert [s.name for s in app_module.make_source_router("BTC-USD").sources] == ["SIM-A", "SIM-B"]

    monkeypatch.setattr(app_module, "live_feed", KrakenFeed())
    router = app_module.make_source_router("BTC-USD")
    assert [s.name for s in router.sources] == ["KRAKEN", "SIM-A"] and router.prefer_primary
    status = app_module.health()
    assert status["mode"] == "live-reference" and status["live_feed"]["connected"] is False
