"""One simulated producer per symbol per app process, with bounded subscriber queues.

This is an in-process demo fanout, not a cross-instance message broker.
"""
import asyncio
import random
from collections import deque
from dataclasses import dataclass, field
from typing import Callable


@dataclass
class _Stream:
    subscribers: set[asyncio.Queue] = field(default_factory=set)
    task: asyncio.Task | None = None


class CapacityExceeded(Exception):
    """Refuse subscribers before allocating resources when capacity is reached."""


class MarketHub:
    def __init__(self, prices: dict[str, float], make_snapshot: Callable, on_tick: Callable | None = None, interval: float = 1.0, max_clients: int = 60, max_per_symbol: int = 30, processor_factory: Callable | None = None, source_factory: Callable | None = None):
        if max_clients < 1 or max_per_symbol < 1:
            raise ValueError("Subscriber limits must be positive")
        self.max_clients = max_clients
        self.max_per_symbol = max_per_symbol
        self.prices = prices
        self.make_snapshot = make_snapshot
        self.on_tick = on_tick
        self.interval = interval
        self.processor_factory = processor_factory
        self.source_factory = source_factory
        self._streams: dict[str, _Stream] = {}
        self.latest_ticks: dict[str, dict] = {}
        self.ticks_generated = 0
        self.queue_updates_dropped = 0
        self.producer_failures = 0
        self.source_failovers = 0
        self.source_failed_attempts = 0
        self.source_processing_samples_us = deque(maxlen=512)
        self.source_failover_samples_us = deque(maxlen=512)

    def subscribe(self, symbol: str) -> asyncio.Queue:
        if symbol not in self.prices:
            raise ValueError("Unknown symbol")
        stream = self._streams.get(symbol)
        total = sum(len(existing.subscribers) for existing in self._streams.values())
        if total >= self.max_clients or (stream is not None and len(stream.subscribers) >= self.max_per_symbol):
            raise CapacityExceeded("WebSocket subscriber capacity reached")
        if stream is None:
            stream = _Stream()
            self._streams[symbol] = stream
        queue: asyncio.Queue = asyncio.Queue(maxsize=1)
        stream.subscribers.add(queue)
        if stream.task is None:
            stream.task = asyncio.create_task(self._produce(symbol, stream))
        return queue

    def unsubscribe(self, symbol: str, queue: asyncio.Queue) -> None:
        stream = self._streams.get(symbol)
        if stream is None:
            return
        stream.subscribers.discard(queue)
        if not stream.subscribers:
            self.latest_ticks.pop(symbol, None)
            self._streams.pop(symbol, None)
            if stream.task:
                stream.task.cancel()

    async def close(self) -> None:
        tasks = [s.task for s in self._streams.values() if s.task]
        self._streams.clear()
        self.latest_ticks.clear()
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    @staticmethod
    def _p95(values) -> float | None:
        if not values:
            return None
        ordered = sorted(values)
        return round(ordered[max(0, int((len(ordered) - 1) * .95 + .5))], 3)

    def connection_stats(self) -> dict:
        return {
            "connected_subscribers": sum(len(s.subscribers) for s in self._streams.values()),
            "active_symbols": len(self._streams),
            "max_subscribers": self.max_clients,
            "max_per_symbol": self.max_per_symbol,
            "ticks_generated": self.ticks_generated,
            "queue_updates_dropped": self.queue_updates_dropped,
            "producer_failures": self.producer_failures,
            "source_failovers": self.source_failovers,
            "source_failed_attempts": self.source_failed_attempts,
            "source_latency_p95_us": self._p95(self.source_processing_samples_us),
            "source_failover_p95_us": self._p95(self.source_failover_samples_us),
            "source_latency_sample_count": len(self.source_processing_samples_us),
        }

    def publish(self, symbol: str, tick: dict) -> None:
        stream = self._streams.get(symbol)
        if stream is None:
            return
        for queue in tuple(stream.subscribers):
            if queue.full():
                queue.get_nowait()  # keep the newest snapshot for a slow consumer
                self.queue_updates_dropped += 1
            queue.put_nowait(tick)

    async def _produce(self, symbol: str, stream: _Stream) -> None:
        rng = random.Random(f"marketstream:{symbol}")
        price = self.prices[symbol]
        sequence = 0
        processor = None
        source_router = None
        live_open = None  # first live price this stream session; basis for change_pct
        try:
            if self.source_factory is not None:
                source_router = self.source_factory(symbol)
            if self.processor_factory is not None:
                processor = self.processor_factory(symbol)
            while stream.subscribers and self._streams.get(symbol) is stream:
                price = max(0.01, price * (1 + rng.gauss(0, 0.0005)))
                vendor = source_router.next(price) if source_router is not None else None
                if vendor is not None:
                    # Continue the simulated walk from the last selected price so a
                    # failover from a live feed does not jump back to a mock level.
                    price = vendor.price
                tick = self.make_snapshot(symbol, vendor.price if vendor else price, sequence)
                if vendor is not None:
                    tick["live_price"] = vendor.source == "KRAKEN"
                    if tick["live_price"] and live_open is None:
                        live_open = vendor.price
                    if live_open is not None and "price" in tick:
                        # A fixed mock reference is meaningless next to real prices.
                        tick["change_pct"] = round((vendor.price / live_open - 1) * 100, 3)
                        tick["change_basis"] = "session_open"
                    tick.update({"source": vendor.source,
                                 "source_sequence": vendor.source_sequence,
                                 "source_failover": vendor.failover})
                    self.source_processing_samples_us.append(vendor.processing_us)
                    self.source_failed_attempts += vendor.attempts - 1
                    tick["source_processing_us"] = vendor.processing_us
                    tick["source_attempts"] = vendor.attempts
                    tick["source_failover_us"] = vendor.failover_us
                    if vendor.failover:
                        self.source_failovers += 1
                        self.source_failover_samples_us.append(vendor.failover_us)
                if processor is not None:
                    # Periodic full-book snapshots bound recovery time in the
                    # synthetic feed; intermediate ticks are L2 delta events.
                    event = (processor.make_delta(tick)
                             if sequence % 30 != 0 and hasattr(processor, "make_delta")
                             else tick)
                    tick = processor.apply(event)
                if self.on_tick is not None:
                    # Persist only one observation per generated tick, not one per client.
                    await asyncio.to_thread(self.on_tick, symbol, tick)
                self.latest_ticks[symbol] = tick
                self.publish(symbol, tick)
                self.ticks_generated += 1
                sequence += 1
                await asyncio.sleep(self.interval)
        except asyncio.CancelledError:
            raise
        except Exception:
            # Record the fault and notify clients. A new subscriber can restart
            # the producer; the error is intentionally visible in diagnostics.
            self.producer_failures += 1
        finally:
            if source_router is not None:
                source_router.close()
            if processor is not None:
                processor.close()
            # A failed producer must not leave hanging subscribers indefinitely.
            if self._streams.get(symbol) is stream:
                self.latest_ticks.pop(symbol, None)
                self._streams.pop(symbol, None)
                for queue in tuple(stream.subscribers):
                    if queue.full():
                        queue.get_nowait()
                    queue.put_nowait(None)
