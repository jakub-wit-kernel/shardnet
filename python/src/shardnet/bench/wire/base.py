# SPDX-License-Identifier: Apache-2.0
"""Codec interface shared by every workload protocol.

A codec makes request bytes and a parser for the replies on one
connection. Parsers are incremental: they accept whatever chunk the
transport delivered and return one outcome code per reply completed by
that chunk ("ok", an HTTP status, a RESP reply type). The connection
pairs each outcome with the oldest request in flight, which is enough
because every protocol here answers in request order.

Parsers never buffer more than their protocol's limits allow; anything
malformed or oversized raises :class:`ProtocolError`, and the connection
is then closed rather than resynchronised.
"""

from __future__ import annotations

import abc

from shardnet.common.errors import ProtocolError

__all__ = ["Codec", "ProtocolError", "ReplyParser"]


class ReplyParser(abc.ABC):
    """Incremental reply parser for one connection."""

    @abc.abstractmethod
    def feed(self, data: bytes) -> list[str]:
        """Consume ``data``; return an outcome code per completed reply."""

    def eof(self) -> list[str]:
        """The peer closed; complete a reply that is delimited by the close."""
        return []

    @property
    def close_after(self) -> bool:
        """True once the peer said it closes after the replies seen so far."""
        return False


class Codec(abc.ABC):
    """Request generator and parser factory for one protocol."""

    @abc.abstractmethod
    def request(self) -> bytes:
        """Bytes of the next request."""

    @abc.abstractmethod
    def new_parser(self) -> ReplyParser:
        """A fresh parser for a new connection."""

    def burst(self, n: int) -> bytes:
        """``n`` requests in one buffer, so a pipeline fill is one write."""
        if n == 1:
            return self.request()
        return b"".join([self.request() for _ in range(n)])
