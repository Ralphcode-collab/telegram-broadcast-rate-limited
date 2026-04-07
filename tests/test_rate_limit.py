"""Token bucket: bursts within capacity, blocks when empty, refills over time."""

from __future__ import annotations

import asyncio
import time

import pytest

from broadcast.rate_limit import TokenBucket


@pytest.mark.asyncio
async def test_burst_consumes_initial_capacity_immediately():
    bucket = TokenBucket(rate=10, burst=5)
    start = time.monotonic()
    for _ in range(5):
        await bucket.acquire()
    assert time.monotonic() - start < 0.05


@pytest.mark.asyncio
async def test_blocks_after_burst_drained():
    bucket = TokenBucket(rate=20, burst=2)
    await bucket.acquire()
    await bucket.acquire()
    start = time.monotonic()
    await bucket.acquire()
    elapsed = time.monotonic() - start
    assert 0.04 < elapsed < 0.15, f"expected ~50ms, got {elapsed*1000:.0f}ms"


@pytest.mark.asyncio
async def test_steady_state_close_to_rate():
    bucket = TokenBucket(rate=50, burst=1)
    await bucket.acquire()
    start = time.monotonic()
    for _ in range(10):
        await bucket.acquire()
    elapsed = time.monotonic() - start
    assert 0.18 < elapsed < 0.40, f"10 tokens at 50/s should take ~200ms, got {elapsed*1000:.0f}ms"


def test_invalid_rate_raises():
    with pytest.raises(ValueError):
        TokenBucket(rate=0)
    with pytest.raises(ValueError):
        TokenBucket(rate=-1)


@pytest.mark.asyncio
async def test_acquire_more_than_capacity_raises():
    bucket = TokenBucket(rate=10, burst=5)
    with pytest.raises(ValueError):
        await bucket.acquire(10)
