# SPDX-License-Identifier: Apache-2.0
"""Clients blocked on list keys (BLPOP, BRPOP, BLMOVE).

A blocked client is a :class:`Waiter` queued, in arrival order, on every
key it waits for. When a write touches such a key the engine marks it
ready; after the writing command finishes, :meth:`BlockingManager.serve_ready`
walks the ready keys and serves their waiters first come, first served.

A waiter is served by running the equivalent non-blocking command
(LPOP, RPOP or LMOVE) for it through the engine. That reuses everything
a normal command gets: type checks, memory accounting, a frozen clock
and propagation to the append-only file in deterministic form.

Timeouts are absolute keyspace-clock deadlines. The server arms a timer
for each one and the cron is a backstop; tests call
:meth:`BlockingManager.expire_due` with a manual clock instead.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from .registry import COMMANDS

if TYPE_CHECKING:
    from .engine import Engine
    from .session import Session

__all__ = ["BlockingManager", "Waiter"]


@dataclass(eq=False, slots=True)
class Waiter:
    """One blocked command: the keys, how to serve it, and when to give up."""

    session: Session
    db: int
    keys: list[bytes]
    deadline_ms: int | None
    # The non-blocking command that serves the waiter from a given key.
    serve_argv: Callable[[bytes], list[bytes]]
    # Turns that command's reply into the blocking command's reply;
    # None means "nothing was there after all, keep waiting".
    wrap: Callable[[bytes, Any], Any]
    timeout_reply: Any
    timer: Any = field(default=None)


class BlockingManager:
    """Registry of blocked clients, keyed by (db, key)."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine
        self.waiting: dict[tuple[int, bytes], deque[Waiter]] = {}
        self.by_session: dict[Session, Waiter] = {}
        self._ready: dict[tuple[int, bytes], None] = {}
        # Set by the server: schedule(delay_seconds, callback) -> handle.
        self.schedule: Callable[[float, Callable[[], None]], Any] | None = None

    def __len__(self) -> int:
        return len(self.by_session)

    def block(self, waiter: Waiter) -> None:
        session = waiter.session
        session.blocked = True
        self.by_session[session] = waiter
        for key in dict.fromkeys(waiter.keys):
            self.waiting.setdefault((waiter.db, key), deque()).append(waiter)
        if waiter.deadline_ms is not None and self.schedule is not None:
            delay = max(0.0, (waiter.deadline_ms - self.engine.keyspace.now()) / 1000)
            waiter.timer = self.schedule(delay, self.expire_due)

    def remove(self, session: Session) -> Waiter | None:
        """Forget ``session``'s waiter (served, timed out or disconnected)."""
        waiter = self.by_session.pop(session, None)
        if waiter is None:
            return None
        session.blocked = False
        if waiter.timer is not None:
            waiter.timer.cancel()
        for key in dict.fromkeys(waiter.keys):
            queue = self.waiting.get((waiter.db, key))
            if queue is not None:
                queue.remove(waiter)
                if not queue:
                    del self.waiting[(waiter.db, key)]
        return waiter

    @property
    def has_ready(self) -> bool:
        return bool(self._ready)

    def signal(self, db: int, key: bytes) -> None:
        """A write touched ``key``; waiters on it may be servable."""
        if (db, key) in self.waiting:
            self._ready[(db, key)] = None

    def serve_ready(self) -> None:
        """Serve waiters on keys that became ready, oldest waiter first."""
        while self._ready:
            ident = next(iter(self._ready))
            del self._ready[ident]
            queue = self.waiting.get(ident)
            # Serving can push to other keys (BLMOVE), readying them in turn.
            while queue:
                if not self._try_serve(queue[0], ident[1]):
                    break
                queue = self.waiting.get(ident)

    def _try_serve(self, waiter: Waiter, key: bytes) -> bool:
        argv = waiter.serve_argv(key)
        spec = COMMANDS[argv[0].lower()]
        session = waiter.session
        reply = self.engine.call(session, spec, argv)
        result = waiter.wrap(key, reply)
        if result is None:
            return False
        self.remove(session)
        session.deliver(result)
        session.resume()
        return True

    def expire_due(self) -> None:
        """Answer every waiter whose deadline has passed."""
        now = self.engine.keyspace.clock.now_ms()
        for session, waiter in list(self.by_session.items()):
            if waiter.deadline_ms is not None and waiter.deadline_ms <= now:
                self.remove(session)
                session.deliver(waiter.timeout_reply)
                session.resume()
