"""Offline tests for the live WebSocket benchmark; no network or websockets package needed."""
import asyncio
import json

import pytest

from scripts.benchmark_live import (ClientResult, analyze, assign_symbols, percentile,
                                    run, run_client)


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


class FakeSocket:
    """Yields queued messages, advancing a fake clock by `step` seconds per message."""

    def __init__(self, messages, clock, step=1.0):
        self.messages = list(messages)
        self.clock = clock
        self.step = step
        self.closed = False

    async def recv(self):
        if not self.messages:
            self.clock.now += 100  # past any deadline
            raise ConnectionError("closed")
        self.clock.now += self.step
        return self.messages.pop(0)

    async def close(self):
        self.closed = True


def test_percentile_nearest_rank():
    assert percentile([], 0.5) is None
    assert percentile([1, 2, 3, 4, 5], 0.5) == 3
    assert percentile([1, 2, 3, 4, 5], 0.95) == 5


def test_assign_symbols_respects_server_limits():
    assert assign_symbols(4) == ["BTC-USD", "ETH-USD", "SOL-USD", "BTC-USD"]
    for bad in (0, 61):
        with pytest.raises(ValueError):
            assign_symbols(bad)


def test_analyze_counts_gaps_duplicates_and_reordering():
    r = ClientResult(0, "BTC-USD", connect_ms=50.0,
                     arrivals=[(1, 0.0), (2, 1.0), (2, 1.1), (5, 4.0), (4, 4.5), (6, 5.0)])
    report = analyze([r])
    assert report["missed_sequences"] == 2       # 3 and 4 missing before 5
    assert report["duplicate_messages"] == 1
    assert report["out_of_order_messages"] == 1  # late 4 after 5
    assert report["messages_delivered"] == 6
    assert report["inter_arrival_ms"]["count"] == 3  # 1->2, 2->5, 5->6


def test_fanout_skew_uses_same_sequence_across_clients():
    a = ClientResult(0, "BTC-USD", connect_ms=10, arrivals=[(7, 10.000), (8, 11.000)])
    b = ClientResult(1, "BTC-USD", connect_ms=12, arrivals=[(7, 10.020), (8, 11.005)])
    c = ClientResult(2, "ETH-USD", connect_ms=11, arrivals=[(7, 50.0)])  # other symbol: ignored
    report = analyze([a, b, c])
    assert report["fanout_skew_ms"]["count"] == 2
    assert report["fanout_skew_ms"]["max"] == pytest.approx(20.0, abs=0.01)
    assert report["clients_failed"] == 0


def test_run_client_records_arrivals_and_stops_at_deadline():
    clock = FakeClock()
    messages = [json.dumps({"sequence": i, "symbol": "BTC-USD"}) for i in range(10)]
    socket = FakeSocket(messages, clock)

    async def connect(url):
        assert url == "wss://example.test/ws/BTC-USD"
        clock.now += 0.25
        return socket

    result = asyncio.run(run_client(0, "wss://example.test/", "BTC-USD", 3.5, connect, clock))
    assert result.error is None
    assert result.connect_ms == 250.0
    assert [s for s, _ in result.arrivals] == [0, 1, 2]
    assert socket.closed


@pytest.mark.parametrize("payload,error", [("not json", "invalid-json"),
                                           (json.dumps({"price": 1}), "missing-sequence")])
def test_run_client_rejects_bad_messages(payload, error):
    clock = FakeClock()

    async def connect(url):
        return FakeSocket([payload], clock)

    result = asyncio.run(run_client(0, "wss://x.test", "BTC-USD", 5, connect, clock))
    assert result.error == error


def test_connect_failure_is_reported_not_hidden():
    async def connect(url):
        raise OSError("refused")

    results = asyncio.run(run("wss://x.test", 2, 1, connect))
    report = analyze(results)
    assert report["clients_failed"] == 2
    assert report["failure_reasons"] == ["connect:OSError"]
    assert report["connect_ms"]["count"] == 0
