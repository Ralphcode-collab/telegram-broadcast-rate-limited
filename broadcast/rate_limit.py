"""Asyncio-safe token bucket rate limiter.

Refills `rate` tokens per second, capped at `burst`. `acquire()` blocks
until at least one token is available — never spins, uses `asyncio.sleep`
on a deadline calculated from current bucket state.
"""

from __future__ import annotations

import asyncio
import time


class TokenBucket:
    def __init__(self, rate: float, *, burst: int | None = None) -> None:
        if rate <= 0:
            raise ValueError("rate must be positive")
        self._rate = float(rate)
        self._capacity = float(burst if burst is not None else rate)
        self._tokens = self._capacity
        self._updated_at = time.monotonic()
        self._lock = asyncio.Lock()

    @property
    def rate(self) -> float:
        return self._rate

    def _refill(self) -> None:
        now = time.monotonic()
        elapsed = now - self._updated_at
        if elapsed > 0:
            self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)
            self._updated_at = now

    async def acquire(self, n: int = 1) -> None:
        if n <= 0:
            return
        if n > self._capacity:
            raise ValueError(f"requested {n} tokens > bucket capacity {self._capacity}")
        async with self._lock:
            while True:
                self._refill()
                if self._tokens >= n:
                    self._tokens -= n
                    return
                deficit = n - self._tokens
                wait_sec = deficit / self._rate
                await asyncio.sleep(wait_sec)
