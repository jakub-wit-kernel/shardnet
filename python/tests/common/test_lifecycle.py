# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
import os
import signal

import pytest

from shardnet.common.lifecycle import (
    Service,
    ShutdownSignal,
    run_service,
    wait_for_signal,
)


class FakeService:
    def __init__(self) -> None:
        self.events: list[str] = []

    async def start(self) -> None:
        self.events.append("start")

    async def stop(self, drain: float) -> None:
        self.events.append(f"stop:{drain}")


def test_protocol_is_runtime_checkable() -> None:
    assert isinstance(FakeService(), Service)
    assert not isinstance(object(), Service)


async def test_run_service_stops_on_sigterm() -> None:
    svc = FakeService()
    ready: list[bool] = []

    async def on_ready() -> None:
        ready.append(True)
        os.kill(os.getpid(), signal.SIGTERM)

    sig = await asyncio.wait_for(run_service(svc, drain=1.5, on_ready=on_ready), 5)
    assert sig == signal.SIGTERM
    assert svc.events == ["start", "stop:1.5"]
    assert ready == [True]


async def test_run_service_with_manual_trigger() -> None:
    svc = FakeService()
    stop = ShutdownSignal(signals=())
    task = asyncio.create_task(run_service(svc, shutdown=stop, on_ready=lambda: None))
    await asyncio.sleep(0.01)
    assert svc.events == ["start"]
    stop.trigger()
    assert await asyncio.wait_for(task, 2) is None
    assert svc.events == ["start", "stop:5.0"]


async def test_stop_runs_even_if_on_ready_fails() -> None:
    svc = FakeService()

    def boom() -> None:
        raise RuntimeError("ready failed")

    with pytest.raises(RuntimeError, match="ready failed"):
        await run_service(svc, on_ready=boom, shutdown=ShutdownSignal(signals=()))
    assert svc.events == ["start", "stop:5.0"]


async def test_wait_for_signal_returns_the_signal() -> None:
    loop = asyncio.get_running_loop()
    loop.call_later(0.01, os.kill, os.getpid(), signal.SIGINT)
    assert await asyncio.wait_for(wait_for_signal(), 5) == signal.SIGINT


async def test_handlers_are_removed_on_exit() -> None:
    async with ShutdownSignal([signal.SIGUSR1]) as stop:
        assert not stop.is_set()
    # After exit the default disposition is back: ignore it for the check.
    previous = signal.signal(signal.SIGUSR1, signal.SIG_IGN)
    signal.signal(signal.SIGUSR1, previous)
    assert previous in (signal.SIG_DFL, signal.default_int_handler)


async def test_first_signal_wins() -> None:
    stop = ShutdownSignal(signals=())
    stop._fire(signal.SIGTERM)
    stop._fire(signal.SIGINT)
    assert stop.received == signal.SIGTERM
    await asyncio.wait_for(stop.wait(), 1)
