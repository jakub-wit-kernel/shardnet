# SPDX-License-Identifier: Apache-2.0
"""Caching forwarder: answers recursive queries via upstream resolvers.

A query is answered from the cache when possible. Otherwise it goes to
the upstreams, fastest first by smoothed RTT, each try with a fresh
random query ID. An upstream that times out, fails or answers SERVFAIL,
REFUSED, NOTIMP or FORMERR is skipped for the next, and the whole list
is tried up to ``attempts`` times within an overall time limit. If
nothing works the client gets SERVFAIL, which is not cached.

Upstream responses are only accepted after :mod:`.transport` has
checked source address, ID and question.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence

from shardnet.common.clock import Deadline
from shardnet.common.log import get_logger

from .cache import Cache, CachedAnswer
from .constants import Flag, Rcode
from .message import Edns, Message, Question
from .transport import QueryError, Server, exchange, new_query_id
from .upstream import UpstreamPool

__all__ = ["Forwarder"]

log = get_logger("dns")

# Upstream rcodes that say "this server cannot help", not "no such name".
_TRY_NEXT = frozenset({Rcode.SERVFAIL, Rcode.REFUSED, Rcode.NOTIMP, Rcode.FORMERR})


class Forwarder:
    """A :class:`~.server.QueryHandler` that forwards and caches."""

    def __init__(
        self,
        upstreams: Sequence[Server],
        *,
        cache: Cache | None = None,
        timeout: float = 2.0,
        attempts: int = 2,
        total_timeout: float = 6.0,
    ) -> None:
        if attempts < 1:
            raise ValueError("attempts must be at least 1")
        self.pool = UpstreamPool(upstreams)
        self.cache = cache if cache is not None else Cache()
        self.timeout = timeout
        self.attempts = attempts
        self.total_timeout = total_timeout
        self.upstream_queries = 0

    async def resolve(self, query: Message) -> Message:
        question = query.question
        response = query.make_response()
        response.flags |= Flag.RA
        result = self.cache.get(question)
        if result is None:
            result = await self._fetch(question)
        response.rcode = result.rcode
        response.answer = result.answer
        response.authority = result.authority
        return response

    async def _fetch(self, question: Question) -> CachedAnswer:
        deadline = Deadline(self.total_timeout)
        loop = asyncio.get_running_loop()
        for _ in range(self.attempts):
            for upstream in self.pool.order():
                remaining = deadline.remaining()
                if not remaining:
                    return _servfail()
                query = Message(
                    id=new_query_id(),
                    flags=Flag.RD,
                    questions=[question],
                    edns=Edns(),
                )
                started = loop.time()
                self.upstream_queries += 1
                try:
                    reply = await exchange(
                        query, upstream.server, min(self.timeout, remaining)
                    )
                except QueryError as e:
                    upstream.record_failure(loop.time() - started)
                    log.debug("upstream %s failed: %s", upstream.server, e)
                    continue
                if reply.rcode in _TRY_NEXT:
                    upstream.record_failure(loop.time() - started)
                    log.debug("upstream %s said %s", upstream.server, reply.rcode)
                    continue
                upstream.record_success(loop.time() - started)
                self.cache.put(question, reply)
                return CachedAnswer(reply.rcode, reply.answer, reply.authority)
        log.warning("all upstreams failed for %s", question.to_text())
        return _servfail()


def _servfail() -> CachedAnswer:
    return CachedAnswer(Rcode.SERVFAIL, [], [])
