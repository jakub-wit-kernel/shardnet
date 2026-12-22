# SPDX-License-Identifier: Apache-2.0
"""Concurrency limits: slots, the bounded wait queue, timeouts and shedding."""

from __future__ import annotations

import asyncio

import pytest

from shardnet.gateway.concurrency import ConcurrencyLimiter, LimitExceededError


async def settle() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


async def test_slots_up_to_the_limit() -> None:
    limiter = ConcurrencyLimiter(2)
    await limiter.acquire()
    await limiter.acquire()
    assert limiter.active == 2
    with pytest.raises(LimitExceededError) as info:
        await limiter.acquire()
    assert info.value.shed
    assert limiter.shed == 1
    limiter.release()
    await limiter.acquire()
    assert limiter.active == 2


async def test_waiters_get_freed_slots_in_order() -> None:
    limiter = ConcurrencyLimiter(1, queue=2, timeout=5.0)
    await limiter.acquire()
    order: list[str] = []

    async def wait(name: str) -> None:
        await limiter.acquire()
        order.append(name)

    first = asyncio.create_task(wait("first"))
    await settle()
    second = asyncio.create_task(wait("second"))
    await settle()
    assert limiter.waiting == 2
    with pytest.raises(LimitExceededError):
        await limiter.acquire()  # the queue is full
    limiter.release()
    await first
    assert order == ["first"]
    assert limiter.active == 1
    limiter.release()
    await second
    assert order == ["first", "second"]
    limiter.release()
    assert limiter.active == 0


async def test_queue_wait_times_out() -> None:
    limiter = ConcurrencyLimiter(1, queue=1, timeout=0.05)
    await limiter.acquire()
    with pytest.raises(LimitExceededError) as info:
        await limiter.acquire()
    assert not info.value.shed
    assert limiter.timed_out == 1
    assert limiter.waiting == 0
    limiter.release()
    assert limiter.active == 0


async def test_cancelled_waiter_leaves_the_queue() -> None:
    limiter = ConcurrencyLimiter(1, queue=1, timeout=5.0)
    await limiter.acquire()
    task = asyncio.create_task(limiter.acquire())
    await settle()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert limiter.waiting == 0
    limiter.release()
    assert limiter.active == 0


async def test_slot_handed_over_while_cancelling_is_passed_on() -> None:
    limiter = ConcurrencyLimiter(1, queue=2, timeout=5.0)
    await limiter.acquire()
    doomed = asyncio.create_task(limiter.acquire())
    await settle()
    survivor = asyncio.create_task(limiter.acquire())
    await settle()
    # The slot goes to the first waiter, which is cancelled before it runs.
    limiter.release()
    doomed.cancel()
    with pytest.raises(asyncio.CancelledError):
        await doomed
    await asyncio.wait_for(survivor, 1.0)
    assert limiter.active == 1
    assert limiter.waiting == 0


async def test_newcomers_do_not_overtake_waiters() -> None:
    limiter = ConcurrencyLimiter(1, queue=1, timeout=0.1)
    await limiter.acquire()
    waiter = asyncio.create_task(limiter.acquire())
    await settle()
    limiter.release()
    # The slot belongs to the waiter even before it has run, so the
    # newcomer queues behind it and times out.
    with pytest.raises(LimitExceededError) as info:
        await limiter.acquire()
    assert not info.value.shed
    await waiter
    assert limiter.active == 1


def test_status_and_validation() -> None:
    limiter = ConcurrencyLimiter(3, queue=1)
    assert limiter.status() == {
        "limit": 3,
        "active": 0,
        "waiting": 0,
        "shed": 0,
        "timed_out": 0,
    }
    with pytest.raises(ValueError, match="concurrency"):
        ConcurrencyLimiter(0)
