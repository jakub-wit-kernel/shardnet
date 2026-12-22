# SPDX-License-Identifier: Apache-2.0
"""The echo service: every byte and every datagram goes straight back.

This is ``snserver``'s handler pair. It is also the smallest complete
example of the handler API: consume everything, send it back, and let
the runtime handle partial writes, backpressure and closing.
"""

from __future__ import annotations

from .connection import Connection
from .handler import Handler, PeerAddress
from .udp import DatagramEndpoint

__all__ = ["EchoHandler"]


class EchoHandler(Handler):
    """TCP and UDP echo."""

    def on_data(self, conn: Connection, data: memoryview | bytes) -> int:
        # A failed send raises and closes the connection, which is what
        # snserver's "return -1" does.
        conn.send(data)
        return len(data)

    def on_datagram(
        self, endpoint: DatagramEndpoint, data: bytes, addr: PeerAddress
    ) -> None:
        endpoint.sendto(data, addr)
