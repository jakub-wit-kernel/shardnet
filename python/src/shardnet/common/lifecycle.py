# SPDX-License-Identifier: Apache-2.0
"""Running a service until a signal arrives, then draining it gracefully.

Every shardnet service implements the small :class:`Service` protocol:
``start()`` binds and begins serving, ``stop(drain)`` stops accepting,
lets in-flight work finish for at most ``drain`` seconds, then closes
everything. :func:`run_service` wires that to SIGINT and SIGTERM the same
way ``snserver`` does.
"""

from __future__ import annotations

import asyncio
import contextlib
import signal
from collections.abc import Awaitable, Callable, Iterable
from typing import Protocol, runtime_checkable

from .log import get_logger

__all__ = [
    "Service",
    "ShutdownSignal",
    "run_service",
    "wait_for_signal",
]

log = get_logger("lifecycle")

DEFAULT_SIGNALS = (signal.SIGINT, signal.SIGTERM)


@runtime_checkable
class Service(Protocol):
    """Anything that can be started and gracefully stopped."""

    async def start(self) -> None: ...

    async def stop(self, drain: float) -> None: ...


class ShutdownSignal:
    """An asyncio event set by the first of ``signals`` to arrive.

    Use as an async context manager so the handlers are removed again::

        async with ShutdownSignal() as stop:
            await stop.wait()
            print("got", stop.received)
    """

    def __init__(self, signals: Iterable[signal.Signals] = DEFAULT_SIGNALS) -> None:
        self._signals = tuple(signals)
        self._event = asyncio.Event()
        self.received: signal.Signals | None = None
        self._installed: list[signal.Signals] = []

    def _fire(self, sig: signal.Signals) -> None:
        if self.received is None:
            self.received = sig
        self._event.set()

    def trigger(self) -> None:
        """Request shutdown without a signal (tests, admin endpoints)."""
        self._event.set()

    def is_set(self) -> bool:
        return self._event.is_set()

    async def wait(self) -> None:
        await self._event.wait()

    async def __aenter__(self) -> ShutdownSignal:
        loop = asyncio.get_running_loop()
        for sig in self._signals:
            try:
                loop.add_signal_handler(sig, self._fire, sig)
            except (NotImplementedError, RuntimeError, ValueError):
                # Not the main thread, or not supported: trigger() still works.
                continue
            self._installed.append(sig)
        return self

    async def __aexit__(self, *exc: object) -> None:
        loop = asyncio.get_running_loop()
        for sig in self._installed:
            with contextlib.suppress(Exception):
                loop.remove_signal_handler(sig)
        self._installed.clear()


async def wait_for_signal(
    signals: Iterable[signal.Signals] = DEFAULT_SIGNALS,
) -> signal.Signals | None:
    """Block until one of ``signals`` arrives and return it."""
    async with ShutdownSignal(signals) as stop:
        await stop.wait()
        return stop.received


async def run_service(
    service: Service,
    *,
    drain: float = 5.0,
    on_ready: Callable[[], Awaitable[None] | None] | None = None,
    shutdown: ShutdownSignal | None = None,
) -> signal.Signals | None:
    """Start ``service``, wait for SIGINT/SIGTERM, then stop it gracefully.

    ``on_ready`` runs once the service has started, which is the place to
    print the "listening ..." line scripts wait for. Returns the signal that
    ended the run (None when stopped via ``shutdown.trigger()``).
    """
    stop = shutdown if shutdown is not None else ShutdownSignal()
    async with stop:
        await service.start()
        try:
            if on_ready is not None:
                result = on_ready()
                if result is not None:
                    await result
            await stop.wait()
            if stop.received is not None:
                log.info(
                    "received %s, draining (up to %.1f s)", stop.received.name, drain
                )
        finally:
            await service.stop(drain)
    return stop.received
