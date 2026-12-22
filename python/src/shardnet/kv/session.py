# SPDX-License-Identifier: Apache-2.0
"""Per-client state, independent of the socket that carries it.

A :class:`Session` is what Redis calls a client: selected database,
protocol version, name, authentication, the MULTI queue and WATCHed
keys, subscriptions and blocking state. The network layer owns one per
connection and supplies two callbacks, ``deliver`` for out-of-band
replies (pub/sub messages, a reply to a blocked command) and ``close``
for server-initiated disconnects. Tests drive sessions without sockets.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .db import Database
    from .engine import Engine

__all__ = ["Session"]


class Session:
    """One client's state. ``deliver`` and ``close`` reach its connection."""

    def __init__(
        self,
        engine: Engine,
        session_id: int,
        *,
        addr: str = "",
        laddr: str = "",
        deliver: Callable[[Any], None] | None = None,
        close: Callable[[bool], None] | None = None,
        output_size: Callable[[], int] | None = None,
        input_size: Callable[[], int] | None = None,
        resume: Callable[[], None] | None = None,
    ) -> None:
        self.engine = engine
        self.id = session_id
        self.addr = addr
        self.laddr = laddr
        self._deliver = deliver
        self._close = close
        self._output_size = output_size
        self._input_size = input_size
        self._resume = resume
        self.name = b""
        self.protocol = 2
        self.db_index = 0
        self.authenticated = False
        now = engine.keyspace.clock.now_ms()
        self.created_ms = now
        self.last_active_ms = now
        self.last_command = "NULL"
        self.closing = False
        # True while a blocking command (BLPOP ...) waits for data.
        self.blocked = False
        # Set by QUIT: close once the pending replies have been written.
        self.close_after_reply = False
        # MULTI state: the queued commands, and whether queueing failed.
        self.multi: list[list[bytes]] | None = None
        self.multi_error = False
        # WATCH state: (db, key) -> whether the key was live when watched.
        self.watched: dict[tuple[int, bytes], bool] = {}
        self.watch_dirty = False
        self.channels: set[bytes] = set()
        self.patterns: set[bytes] = set()
        # Time (ms) the output buffer first exceeded the soft limit.
        self.soft_limit_since: int | None = None

    def __repr__(self) -> str:
        return f"Session(id={self.id}, addr={self.addr!r})"

    @property
    def db(self) -> Database:
        return self.engine.keyspace.dbs[self.db_index]

    @property
    def subscriptions(self) -> int:
        return len(self.channels) + len(self.patterns)

    @property
    def in_pubsub_mode(self) -> bool:
        """RESP2 clients with subscriptions may only run the pub/sub subset."""
        return self.protocol == 2 and self.subscriptions > 0

    def output_size(self) -> int:
        """Bytes queued for this client but not yet sent."""
        return self._output_size() if self._output_size is not None else 0

    def input_size(self) -> int:
        """Bytes received but not yet parsed into a command."""
        return self._input_size() if self._input_size is not None else 0

    def deliver(self, reply: Any) -> None:
        """Send an out-of-band reply or push message to the client."""
        if self._deliver is not None and not self.closing:
            self._deliver(reply)

    def resume(self) -> None:
        """A blocked command was answered: continue with pipelined input."""
        if self._resume is not None and not self.closing:
            self._resume()

    def close(self, *, abort: bool = False) -> None:
        """Ask the connection to disconnect this client.

        ``abort`` discards unsent output instead of flushing it first, for
        clients disconnected because their output grew too large.
        """
        if self.closing:
            return
        self.closing = True
        if self._close is not None:
            self._close(abort)
