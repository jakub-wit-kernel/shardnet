# SPDX-License-Identifier: Apache-2.0
"""Active health checks: probing every endpoint on a timer.

For each upstream with a ``health_check`` table, one task wakes every
``interval`` and probes all of its endpoints at once with ``GET
<path>`` on a fresh connection (a pooled one would test the pool, not
the endpoint's ability to accept connections). A probe passes if the
status is one of ``expected_status`` within ``timeout``.

Verdicts need agreement: a healthy endpoint is taken out after
``fall`` consecutive failed probes and an unhealthy one comes back
after ``rise`` consecutive passes, which keeps one lost packet from
flapping an endpoint. An endpoint that comes back starts slow start.

The checker works on one :class:`~.state.GatewayState`; a reload stops
it and starts one for the new state, whose endpoints carry over the
health of unchanged addresses.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Callable

from shardnet.common.log import get_logger
from shardnet.http.headers import Headers
from shardnet.http.wire import encode_request_head

from .config import HealthCheckConfig
from .endpoint import Endpoint
from .state import GatewayState, UpstreamGroup
from .upstream import UpstreamConnection, UpstreamError

__all__ = ["HealthChecker", "probe", "record_result"]

log = get_logger("gateway.health")

USER_AGENT = "shardnet-gateway-health"


async def probe(ep: Endpoint, check: HealthCheckConfig) -> bool:
    """One health check of ``ep``: True if it answered as expected in time."""
    conn: UpstreamConnection | None = None
    try:
        async with asyncio.timeout(check.timeout):
            conn = await UpstreamConnection.open(
                ep.host, ep.port, connect_timeout=check.timeout
            )
            headers = Headers(
                [
                    ("Host", check.host or ep.key),
                    ("User-Agent", USER_AGENT),
                    ("Connection", "close"),
                ]
            )
            conn.begin("GET")
            conn.write(encode_request_head("GET", check.path, headers))
            head = await conn.response_head()
    except (TimeoutError, UpstreamError, OSError):
        return False
    finally:
        if conn is not None:
            conn.abort()
    return head.status in check.expected_status


def record_result(
    ep: Endpoint, passed: bool, check: HealthCheckConfig, now: float
) -> bool | None:
    """Count one probe result; return the new verdict if it changed."""
    if passed:
        ep.check_streak = max(ep.check_streak, 0) + 1
    else:
        ep.check_streak = min(ep.check_streak, 0) - 1
    if ep.healthy and ep.check_streak <= -check.fall:
        ep.healthy = False
        return False
    if not ep.healthy and ep.check_streak >= check.rise:
        ep.healthy = True
        ep.recover(now)
        return True
    return None


class HealthChecker:
    """Probes the endpoints of every upstream that has a health check."""

    def __init__(
        self,
        state: GatewayState,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._state = state
        self._clock = clock
        self._tasks: list[asyncio.Task[None]] = []
        self.rounds = 0

    def start(self) -> None:
        loop = asyncio.get_running_loop()
        for group in self._state.upstreams.values():
            if group.config.health_check is not None:
                self._tasks.append(loop.create_task(self._run(group)))

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._tasks.clear()

    async def check_once(self, group: UpstreamGroup) -> None:
        """Probe every endpoint of ``group`` once and record the results."""
        check = group.config.health_check
        if check is None:
            return
        results = await asyncio.gather(*(probe(ep, check) for ep in group.endpoints))
        now = self._clock()
        for ep, passed in zip(group.endpoints, results, strict=True):
            changed = record_result(ep, passed, check, now)
            if changed is not None:
                log.warning(
                    "upstream %s endpoint %s is now %s",
                    group.name,
                    ep.key,
                    "healthy" if changed else "unhealthy",
                )
        self.rounds += 1

    async def _run(self, group: UpstreamGroup) -> None:
        check = group.config.health_check
        if check is None:
            return
        while True:
            started = asyncio.get_running_loop().time()
            try:
                await self.check_once(group)
            except Exception:
                log.exception("health checks for upstream %s failed", group.name)
            elapsed = asyncio.get_running_loop().time() - started
            await asyncio.sleep(max(0.0, check.interval - elapsed))
