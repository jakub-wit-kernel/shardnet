# SPDX-License-Identifier: Apache-2.0
"""Asyncio stub resolver: ask a recursive server, get typed records back.

:meth:`StubResolver.resolve` sends one question to the configured
servers in turn (each try with a new random ID, over UDP with TCP
fallback on truncation), follows the CNAME chain inside the answer and
returns the records of the requested type with their typed rdata.
Negative outcomes are exceptions, so callers cannot mistake "no such
name" for an empty list::

    resolver = StubResolver([Server("127.0.0.1", 5353)])
    answer = await resolver.resolve("www.example.com", "AAAA")
    for rdata in answer:
        print(rdata.address)

:meth:`StubResolver.query` returns the raw response for tools such as
``shardnet dns query`` that want to show everything.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass

from shardnet.common.clock import Deadline

from .constants import Flag, Rcode, RRClass, RRType, rcode_to_text, type_from_text
from .errors import DnsError
from .message import Edns, Message, Question, ResourceRecord
from .name import Name
from .rdata import CNAME, Rdata
from .transport import QueryError, QueryTimeoutError, Server, exchange, new_query_id

__all__ = [
    "Answer",
    "NXDomainError",
    "NoAnswerError",
    "ResolveError",
    "StubResolver",
]

MAX_CHAIN = 16


class ResolveError(DnsError):
    """The server answered, but not with the records asked for."""

    def __init__(self, message: str, response: Message | None = None) -> None:
        super().__init__(message)
        self.response = response


class NXDomainError(ResolveError):
    """The name does not exist."""


class NoAnswerError(ResolveError):
    """The name exists but has no records of the requested type."""


@dataclass(frozen=True)
class Answer:
    """The records answering a question, after following CNAMEs."""

    name: Name
    rrtype: int
    canonical_name: Name
    records: list[ResourceRecord]
    response: Message

    @property
    def rdatas(self) -> list[Rdata]:
        return [rr.rdata for rr in self.records]

    @property
    def ttl(self) -> int:
        return min(rr.ttl for rr in self.records)

    def __iter__(self) -> Iterator[Rdata]:
        return iter(self.rdatas)

    def __len__(self) -> int:
        return len(self.records)


def _follow_chain(
    answer: list[ResourceRecord], name: Name, rrtype: int
) -> tuple[Name, list[ResourceRecord]]:
    """The final name of the CNAME chain from ``name`` and its records."""
    for _ in range(MAX_CHAIN):
        found = [rr for rr in answer if rr.name == name and rr.rrtype == rrtype]
        if found or rrtype == RRType.CNAME:
            return name, found
        cname = next(
            (rr for rr in answer if rr.name == name and rr.rrtype == RRType.CNAME),
            None,
        )
        if cname is None or not isinstance(cname.rdata, CNAME):
            return name, []
        name = cname.rdata.target
    return name, []


class StubResolver:
    """Sends queries to recursive servers (see the module docstring)."""

    def __init__(
        self,
        servers: Sequence[Server],
        *,
        timeout: float = 2.0,
        attempts: int = 2,
        tcp: bool = False,
        edns_payload: int | None = 1232,
    ) -> None:
        if not servers:
            raise ValueError("at least one server is required")
        if attempts < 1:
            raise ValueError("attempts must be at least 1")
        self.servers = list(servers)
        self.timeout = timeout
        self.attempts = attempts
        self.tcp = tcp
        self.edns_payload = edns_payload

    async def query(
        self, name: str | Name, rrtype: int | str = RRType.A, rrclass: int = RRClass.IN
    ) -> Message:
        """The first usable response; SERVFAIL and REFUSED try the next server.

        If every try fails, the last error response is returned, or the
        last transport error is raised (:class:`QueryTimeoutError` when
        nothing answered in time).
        """
        question = Question(
            name if isinstance(name, Name) else Name.from_text(name),
            type_from_text(rrtype) if isinstance(rrtype, str) else rrtype,
            rrclass,
        )
        last_response: Message | None = None
        last_error: QueryError = QueryTimeoutError("no servers tried")
        deadline = Deadline(self.timeout * self.attempts * len(self.servers))
        for _ in range(self.attempts):
            for server in self.servers:
                remaining = deadline.remaining()
                if not remaining:
                    break
                query = Message(
                    id=new_query_id(),
                    flags=Flag.RD,
                    questions=[question],
                    edns=None if self.edns_payload is None else Edns(self.edns_payload),
                )
                try:
                    response = await exchange(
                        query, server, min(self.timeout, remaining), tcp=self.tcp
                    )
                except QueryError as e:
                    last_error = e
                    continue
                if response.rcode in (Rcode.SERVFAIL, Rcode.REFUSED):
                    last_response = response
                    continue
                return response
        if last_response is not None:
            return last_response
        raise last_error

    async def resolve(self, name: str | Name, rrtype: int | str = RRType.A) -> Answer:
        """Typed records for ``name``; raises on NXDOMAIN, NODATA or errors."""
        response = await self.query(name, rrtype)
        question = response.questions[0] if response.questions else None
        if question is None:
            raise ResolveError("response has no question", response)
        if response.rcode == Rcode.NXDOMAIN:
            raise NXDomainError(f"{question.name}: no such name", response)
        if response.rcode != Rcode.NOERROR:
            raise ResolveError(
                f"{question.name}: server answered {rcode_to_text(response.rcode)}",
                response,
            )
        final, records = _follow_chain(response.answer, question.name, question.rrtype)
        if not records:
            raise NoAnswerError(f"{final}: no records of the requested type", response)
        return Answer(question.name, question.rrtype, final, records, response)
