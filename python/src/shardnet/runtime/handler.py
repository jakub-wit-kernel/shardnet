# SPDX-License-Identifier: Apache-2.0
"""The application callback interface, shaped like the C ``sn_handlers``.

Subclass :class:`Handler` and override what you need. One handler object
serves every connection of a worker; per-connection state belongs in
``conn.user``. All callbacks run on the worker's event loop and must not
block it.

``on_data`` receives every input byte not yet consumed, oldest first, and
returns how many it consumed. Unconsumed bytes are kept and presented
again with new data appended, so a protocol parser can wait for a whole
frame without buffering itself. Returning -1 (or raising) closes the
connection immediately.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any, TypeAlias

if TYPE_CHECKING:
    from .connection import Connection
    from .udp import DatagramEndpoint

__all__ = ["Handler", "HandlerSpec", "PeerAddress", "overrides", "resolve_handler"]

PeerAddress: TypeAlias = tuple[Any, ...]
"""A socket address as asyncio reports it: ``(host, port)`` for IPv4."""

CLOSE = -1
"""Return value of :meth:`Handler.on_data` that closes the connection."""


class Handler:
    """Callbacks for one worker's connections and datagrams."""

    def on_open(self, conn: Connection) -> None:
        """A connection was accepted."""

    def on_data(self, conn: Connection, data: memoryview | bytes) -> int:
        """Bytes arrived; return how many were consumed (0..len), or -1.

        ``data`` may be a view of a buffer the worker reuses for the next
        read, so it is valid only during this call: copy with
        ``bytes(data)`` to keep it. Required when TCP is enabled.
        """
        raise NotImplementedError

    def on_close(self, conn: Connection) -> None:
        """The connection is going away; it runs exactly once.

        It can run re-entrantly, inside a ``conn.send()`` that failed or a
        ``conn.close()`` called from ``on_data``. While it runs,
        ``conn.send()`` raises and ``conn.close()`` does nothing.
        """

    def on_writable(self, conn: Connection) -> None:
        """Queued output fell back below half of ``max_pending_out``.

        Output driven by input is throttled for free: reading pauses
        while output is backed up. A handler that produces output on its
        own (streaming a file, say) should stop while ``conn.writable``
        is False and continue from here.
        """

    def on_shutdown(self, conn: Connection) -> None:
        """The worker began a graceful stop; by default, ``conn.close()``.

        Override it to tell the peer first (a goodbye frame, say) or to
        finish an in-flight exchange; whatever is still open when the
        drain deadline passes is closed forcibly.
        """
        conn.close()

    def on_datagram(
        self, endpoint: DatagramEndpoint, data: bytes, addr: PeerAddress
    ) -> None:
        """A UDP datagram arrived; reply with ``endpoint.sendto(data, addr)``.

        Required when UDP is enabled.
        """
        raise NotImplementedError


HandlerSpec: TypeAlias = "Handler | Callable[[int], Handler]"
"""A shared handler, or a factory called with each worker's index."""


def resolve_handler(spec: HandlerSpec, worker: int) -> Handler:
    """The handler worker ``worker`` should use."""
    handler = spec if isinstance(spec, Handler) else spec(worker)
    if not isinstance(handler, Handler):
        raise TypeError(f"handler factory returned {type(handler).__name__}")
    return handler


def overrides(handler: Handler, name: str) -> bool:
    """Whether ``handler`` implements callback ``name`` itself."""
    return getattr(type(handler), name) is not getattr(Handler, name)
