# SPDX-License-Identifier: Apache-2.0
"""JSON-lines control channel between the supervisor and a worker process.

The supervisor and each worker process share one end each of a
``socketpair``. Every message is a JSON object on its own line with an
``"op"`` key naming it:

=============  =========  =================================================
op             direction  meaning
=============  =========  =================================================
``ready``      w -> s     sockets bound; carries ``pid``, ``tcp_port``,
                          ``udp_port``
``stats``      s -> w     request; ``seq`` identifies the request
``stats``      w -> s     reply with the same ``seq``, a ``stats`` object and
                          a ``lifetimes`` histogram; ``seq`` is null in an
                          unsolicited report
``stop``       s -> w     drain for ``drain`` seconds, then exit
``stopped``    w -> s     final report just before a clean exit
=============  =========  =================================================

Both ends are trusted, but lines are still bounded so that a bug on one
side can never make the other buffer without limit.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import socket
from collections.abc import Mapping
from typing import Any

from shardnet.common.errors import ProtocolError

__all__ = ["MAX_LINE", "ControlChannel"]

MAX_LINE = 1 << 20


class ControlChannel:
    """Message framing over an asyncio stream pair."""

    def __init__(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self._reader = reader
        self._writer = writer

    @classmethod
    async def open(cls, sock: socket.socket) -> ControlChannel:
        """Adopt one end of a socketpair on the running loop."""
        reader, writer = await asyncio.open_connection(sock=sock, limit=MAX_LINE)
        return cls(reader, writer)

    def send_nowait(self, msg: Mapping[str, Any]) -> None:
        """Queue ``msg`` without waiting for the peer to read it."""
        if "op" not in msg:
            raise ValueError("control messages need an 'op'")
        line = json.dumps(msg, separators=(",", ":")).encode() + b"\n"
        if len(line) > MAX_LINE:
            raise ValueError(f"control message of {len(line)} bytes is too long")
        self._writer.write(line)

    async def send(self, msg: Mapping[str, Any]) -> None:
        """Send ``msg``; raises ConnectionError if the peer has gone."""
        self.send_nowait(msg)
        await self._writer.drain()

    async def recv(self) -> dict[str, Any] | None:
        """The next message, or None once the peer has closed its end."""
        try:
            line = await self._reader.readline()
        except ValueError:
            raise ProtocolError(f"control line longer than {MAX_LINE} bytes") from None
        except ConnectionError:
            return None
        if not line:
            return None
        if not line.endswith(b"\n"):
            raise ProtocolError("control channel closed mid-message")
        try:
            msg = json.loads(line)
        except (UnicodeDecodeError, json.JSONDecodeError) as e:
            raise ProtocolError(f"bad control message: {e}") from None
        if not isinstance(msg, dict) or not isinstance(msg.get("op"), str):
            raise ProtocolError("control message is not an object with an 'op'")
        return msg

    def close(self) -> None:
        self._writer.close()

    async def wait_closed(self) -> None:
        with contextlib.suppress(ConnectionError):
            await self._writer.wait_closed()
