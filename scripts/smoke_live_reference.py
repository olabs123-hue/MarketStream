"""Live-deployment smoke: prove Kraken-backed WebSocket output, not only /health.

This is an opt-in integration check against the public deployment, not a
production SLA or an automated simulated failover/outage test.
"""
import argparse
import asyncio
import json
import time
import urllib.request

import websockets

SYMBOLS = ("BTC-USD", "ETH-USD", "SOL-USD")


def health(base: str) -> dict:
    req = urllib.request.Request(base.rstrip("/") + "/health",
                                 headers={"User-Agent": "MarketStream-live-smoke/1.0"})
    with urllib.request.urlopen(req, timeout=20) as response:
        return json.load(response)


async def check_symbol(url: str, symbol: str, timeout: float) -> dict:
    async with websockets.connect(
        url.rstrip("/") + "/ws/" + symbol,
        open_timeout=20,
        ping_interval=20,
        max_size=2**20,
    ) as socket:
        deadline = time.monotonic() + timeout
        observed = set()
        while time.monotonic() < deadline:
            payload = json.loads(await asyncio.wait_for(
                socket.recv(), timeout=min(10, max(0.1, deadline - time.monotonic()))
            ))
            source = payload.get("source")
            observed.add(source)
            if (source == "KRAKEN" and payload.get("live_price") is True
                    and payload.get("symbol") == symbol
                    and isinstance(payload.get("price"), (float, int))
                    and payload["price"] > 0
                    and payload.get("simulated") is True):
                return {"symbol": symbol, "source": source,
                        "live_price": True, "price": payload["price"],
                        "synthetic_book": True, "sources_seen": sorted(str(x) for x in observed)}
        raise AssertionError(f"{symbol}: no live KRAKEN reference tick; sources={observed}")


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="https://marketstream-sim-olabs123.onrender.com")
    parser.add_argument("--timeout", type=float, default=45)
    parser.add_argument("--output", default="kraken-live-smoke.json")
    args = parser.parse_args()
    status = health(args.base)
    assert status.get("mode") == "live-reference", status
    feed = status.get("live_feed", {})
    assert feed.get("connected") is True, feed
    assert set(SYMBOLS).issubset(set(feed.get("symbols_with_price", []))), feed

    ws_url = args.base.replace("https://", "wss://").replace("http://", "ws://")
    checks = await asyncio.gather(*(check_symbol(ws_url, symbol, args.timeout)
                                    for symbol in SYMBOLS))
    result = {"kind": "live_reference_smoke", "passed": True,
              "checked_symbols": list(SYMBOLS), "websocket": checks,
              "health_connected_at_start": True,
              "limitations": "One live sample per symbol; not continuous uptime, "
                             "end-to-end latency, exchange order-book data, or "
                             "verified outage/reconnection behavior."}
    with open(args.output, "w", encoding="utf-8") as f:
        json.dump(result, f, indent=2)
        f.write("\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
