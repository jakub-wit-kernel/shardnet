# SPDX-License-Identifier: Apache-2.0
"""Transactions: MULTI, EXEC, DISCARD, WATCH and UNWATCH.

Queueing happens in the engine: while a session is in MULTI, every
command without the ``tx`` flag is checked (existence, arity) and
queued. A command that fails those checks poisons the transaction and
EXEC answers EXECABORT, as Redis does. Errors raised while executing a
queued command are not aborts; they become that command's entry in the
EXEC reply array.

WATCH is optimistic locking. The engine marks a watching session dirty
whenever a watched key is modified; EXEC then returns a null reply and
runs nothing. A watched key that expires after WATCH also fails the
transaction.
"""

from __future__ import annotations

from typing import Any

from ..registry import command
from ..resp import NULL_ARRAY, OK, ReplyError
from ..session import Session


@command("multi", 1, "tx fast")
def multi(s: Session, argv: list[bytes]) -> Any:
    if s.multi is not None:
        raise ReplyError("ERR MULTI calls can not be nested")
    s.multi = []
    s.multi_error = False
    return OK


@command("discard", 1, "tx fast")
def discard(s: Session, argv: list[bytes]) -> Any:
    if s.multi is None:
        raise ReplyError("ERR DISCARD without MULTI")
    s.engine.end_transaction(s)
    return OK


@command("exec", 1, "tx")
def exec_(s: Session, argv: list[bytes]) -> Any:
    if s.multi is None:
        raise ReplyError("ERR EXEC without MULTI")
    engine = s.engine
    queued, failed = s.multi, s.multi_error
    aborted = engine.watch_failed(s)
    engine.end_transaction(s)
    if failed:
        raise ReplyError("EXECABORT Transaction discarded because of previous errors.")
    if aborted:
        return NULL_ARRAY
    replies = engine.run_transaction(s, queued)
    # EXEC itself is never logged; the queued writes were, inside MULTI/EXEC.
    engine.propagate_as()
    return replies


@command("watch", -2, "tx fast", keys=(1, -1, 1))
def watch(s: Session, argv: list[bytes]) -> Any:
    if s.multi is not None:
        raise ReplyError("ERR WATCH inside MULTI is not allowed")
    for key in argv[1:]:
        s.engine.watch(s, key)
    return OK


@command("unwatch", 1, "tx fast")
def unwatch(s: Session, argv: list[bytes]) -> Any:
    s.engine.unwatch_all(s)
    return OK
