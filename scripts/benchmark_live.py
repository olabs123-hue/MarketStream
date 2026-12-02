"""Client-side benchmark of the deployed MarketStream WebSocket feed.

Opens N concurrent WebSocket subscribers against a live deployment and
records, on ONE local clock:

* WebSocket connect time (TCP + TLS + upgrade) per client;
* inter-arrival interval per client (the feed publishes about once per second,
  so the spread around 1000 ms is delivery jitter);
* fan-out skew: for each (symbol, sequence) seen by two or more clients, the
  gap between the first and last local arrival of that same update;
* missed sequence numbers (updates conflated or lost before reaching the
  client), duplicates and out-of-order updates;
* failed connections, including capacity rejections (close code 1013).

It deliberately does NOT report one-way server-to-client latency: the tick's
``timestamp`` comes from the server clock, and comparing it with the local
clock would mostly measure clock skew. Results depend on your network, the
hosting tier and cold starts; they are not a production SLO.

Usage:
    pip install websockets
    python scripts/benchmark_live.py --url wss://marketstream-sim-olabs123.onrender.com \
        --clients 30 --duration 600 --output live-benchmark.json
"""
from __future__ import annotations

import argparse
import asyncio
import json
import platform
import time
import urllib.request
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

SYMBOLS = ("BTC-USD", "ETH-USD", "SOL-USD")
MAX_CLIENTS = 60          # server default MARKETSTREAM_MAX_CLIENTS
MAX_PER_SYMBOL = 30       # server default MARKETSTREAM_MAX_PER_SYMBOL
MAX_DURATION_S = 3600


@dataclass
class ClientResult:
    client_id: int
    symbol: str
    connect_ms: float | None = None
    error: str | None = None
    arrivals: list[tuple[int, float]] = field(default_factory=list)  # (sequence, local monotonic s)


def percentile(values: list[float], fraction: float) -> float | None:
    """Nearest-rank percentile; None for an empty sample."""
    if not values:
        return None
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, int((len(ordered) - 1) * fraction + 0.5)))
    return round(ordered[index], 3)


def summarize(values: list[float]) -> dict[str, float | int | None]:
    return {"count": len(values), "p50": percentile(values, 0.50),
            "p95": percentile(values, 0.95), "p99": percentile(values, 0.99),
            "max": round(max(values), 3) if values else None}


def assign_symbols(clients: int) -> list[str]:
    """Round-robin clients over symbols while respecting server capacity limits."""
    if not 1 <= clients <= MAX_CLIENTS:
        raise ValueError(f"clients must be 1..{MAX_CLIENTS}")
    symbols = [SYMBOLS[i % len(SYMBOLS)] for i in range(clients)]
    if max(symbols.count(s) for s in SYMBOLS) > MAX_PER_SYMBOL:
        raise ValueError("too many clients for one symbol")
    return symbols


def analyze(results: list[ClientResult]) -> dict[str, Any]:
    connect = [r.connect_ms for r in results if r.connect_ms is not None]
    intervals_ms: list[float] = []
    missed = duplicates = out_of_order = delivered = 0
    first_seen: dict[tuple[str, int], list[float]] = defaultdict(list)

    for r in results:
        delivered += len(r.arrivals)
        last_seq: int | None = None
        last_t: float | None = None
        seen: set[int] = set()
        for seq, t in r.arrivals:
            if seq in seen:
                duplicates += 1
                continue
            seen.add(seq)
            if last_seq is not None:
                if seq < last_seq:
                    out_of_order += 1
                    continue
                missed += seq - last_seq - 1
            if last_t is not None:
                intervals_ms.append((t - last_t) * 1000)
            last_seq, last_t = seq, t
            first_seen[(r.symbol, seq)].append(t)

    skew_ms = [(max(ts) - min(ts)) * 1000 for ts in first_seen.values() if len(ts) >= 2]
    failed = [r for r in results if r.error is not None]
    return {
        "clients_requested": len(results),
        "clients_connected": len(connect),
        "clients_failed": len(failed),
        "failure_reasons": sorted({r.error for r in failed if r.error}),
        "messages_delivered": delivered,
        "missed_sequences": missed,
        "duplicate_messages": duplicates,
        "out_of_order_messages": out_of_order,
        "connect_ms": summarize(connect),
        "inter_arrival_ms": summarize(intervals_ms),
        "fanout_skew_ms": summarize(skew_ms),
    }


ConnectFn = Callable[[str], Awaitable[Any]]


async def run_client(client_id: int, base_url: str, symbol: str, duration_s: float,
                     connect: ConnectFn, clock: Callable[[], float] = time.monotonic) -> ClientResult:
    result = ClientResult(client_id, symbol)
    url = f"{base_url.rstrip('/')}/ws/{symbol}"
    started = clock()
    try:
        ws = await connect(url)
    except Exception as exc:  # noqa: BLE001 - recorded, not hidden
        result.error = f"connect:{type(exc).__name__}"
        return result
    result.connect_ms = round((clock() - started) * 1000, 3)
    deadline = clock() + duration_s
    try:
        while (remaining := deadline - clock()) > 0:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=min(remaining, 10.0))
            except asyncio.TimeoutError:
                if deadline - clock() > 0:
                    result.error = "stalled:no message for 10 s"
                break
            arrived = clock()
            if arrived > deadline:
                break  # only count messages inside the measurement window
            try:
                tick = json.loads(raw)
            except (TypeError, ValueError):
                result.error = "invalid-json"
                break
            sequence = tick.get("sequence") if isinstance(tick, dict) else None
            if type(sequence) is not int:
                result.error = "missing-sequence"
                break
            result.arrivals.append((sequence, arrived))
    except Exception as exc:  # noqa: BLE001 - e.g. server closed with 1013 capacity
        result.error = f"stream:{type(exc).__name__}"
    finally:
        try:
            await ws.close()
        except Exception:  # noqa: BLE001
            pass
    return result


def http_health_ms(base_url: str, timeout: float = 90.0) -> float:
    """Time one GET /health. The first call may include a free-tier cold start."""
    http_url = base_url.replace("wss://", "https://").replace("ws://", "http://").rstrip("/")
    started = time.perf_counter()
    with urllib.request.urlopen(f"{http_url}/health", timeout=timeout) as response:
        response.read()
        if response.status != 200:
            raise RuntimeError(f"/health returned {response.status}")
    return round((time.perf_counter() - started) * 1000, 3)


async def run(base_url: str, clients: int, duration_s: float, connect: ConnectFn) -> list[ClientResult]:
    symbols = assign_symbols(clients)
    tasks = [run_client(i, base_url, symbol, duration_s, connect) for i, symbol in enumerate(symbols)]
    return list(await asyncio.gather(*tasks))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--url", required=True, help="wss://host of the deployment")
    parser.add_argument("--clients", type=int, default=30)
    parser.add_argument("--duration", type=float, default=600, help="seconds per client")
    parser.add_argument("--output", default="live-benchmark.json")
    args = parser.parse_args()
    if not args.url.startswith(("wss://", "ws://")):
        parser.error("--url must start with wss:// or ws://")
    if not 1 <= args.duration <= MAX_DURATION_S:
        parser.error(f"--duration must be 1..{MAX_DURATION_S}")

    import websockets  # imported here so the analysis code is testable without it

    async def connect(url: str):
        return await websockets.connect(url, open_timeout=30, max_size=2**20)

    cold_ms = http_health_ms(args.url)          # wakes a sleeping free-tier instance
    warm_ms = [http_health_ms(args.url) for _ in range(5)]
    started_at = datetime.now(timezone.utc).isoformat()
    results = asyncio.run(run(args.url, args.clients, args.duration, connect))
    report = {
        "target": args.url,
        "started_at_utc": started_at,
        "clients": args.clients,
        "duration_s": args.duration,
        "client_platform": platform.platform(),
        "health_first_request_ms": cold_ms,
        "health_warm_ms": summarize(warm_ms),
        **analyze(results),
        "note": "Client-side measurements on one local clock; not one-way latency or an SLO.",
    }
    with open(args.output, "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2)
    print(json.dumps(report, indent=2))
    ok = report["clients_failed"] == 0 and report["messages_delivered"] > 0
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
