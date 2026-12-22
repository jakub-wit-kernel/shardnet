# SPDX-License-Identifier: Apache-2.0
"""CLIENT: inspect, name and kill client connections.

CLIENT LIST and CLIENT INFO describe sessions in Redis's
``key=value`` line format (a subset of its fields). CLIENT KILL accepts
both the legacy ``ip:port`` form and the filter form (ID, ADDR, LADDR,
TYPE, SKIPME); killed clients get their pending output flushed first.
"""

from __future__ import annotations

from typing import Any

from ..errors import SYNTAX, parse_int
from ..registry import command
from ..resp import OK, ReplyError, VerbatimString
from ..session import Session
from .connection import set_client_name


def describe(s: Session, now_ms: int) -> bytes:
    """One CLIENT LIST line for ``s``."""
    flags = ""
    if s.multi is not None:
        flags += "x"
    if s.subscriptions:
        flags += "P"
    if s.blocked:
        flags += "b"
    fields = [
        f"id={s.id}",
        f"addr={s.addr}",
        f"laddr={s.laddr}",
        f"name={s.name.decode('utf-8', 'replace')}",
        f"age={(now_ms - s.created_ms) // 1000}",
        f"idle={(now_ms - s.last_active_ms) // 1000}",
        f"flags={flags or 'N'}",
        f"db={s.db_index}",
        f"sub={len(s.channels)}",
        f"psub={len(s.patterns)}",
        f"multi={-1 if s.multi is None else len(s.multi)}",
        f"qbuf={s.input_size()}",
        f"omem={s.output_size()}",
        f"cmd={s.last_command}",
        "user=default",
        f"resp={s.protocol}",
    ]
    return " ".join(fields).encode()


def _text(s: Session, text: bytes) -> Any:
    return VerbatimString("txt", text) if s.protocol >= 3 else text


def _client_type(s: Session) -> bytes:
    return b"pubsub" if s.subscriptions else b"normal"


def _kill_filters(s: Session, args: list[bytes]) -> list[Session]:
    if len(args) % 2:
        raise ReplyError(SYNTAX)
    candidates = list(s.engine.sessions.values())
    skip_me = True
    for name, value in zip(args[::2], args[1::2], strict=True):
        opt = name.upper()
        if opt == b"ID":
            wanted = parse_int(value)
            candidates = [c for c in candidates if c.id == wanted]
        elif opt == b"ADDR":
            candidates = [c for c in candidates if c.addr.encode() == value]
        elif opt == b"LADDR":
            candidates = [c for c in candidates if c.laddr.encode() == value]
        elif opt == b"TYPE":
            kind = value.lower()
            if kind not in (b"normal", b"pubsub", b"master", b"replica", b"slave"):
                raise ReplyError(f"ERR Unknown client type '{value.decode()}'")
            candidates = [c for c in candidates if _client_type(c) == kind]
        elif opt == b"SKIPME":
            if value.lower() not in (b"yes", b"no"):
                raise ReplyError(SYNTAX)
            skip_me = value.lower() == b"yes"
        else:
            raise ReplyError(SYNTAX)
    return [c for c in candidates if not (skip_me and c is s)]


def _kill(s: Session, args: list[bytes]) -> Any:
    if len(args) == 1:
        targets = [c for c in s.engine.sessions.values() if c.addr.encode() == args[0]]
        if not targets:
            raise ReplyError("ERR No such client")
    else:
        targets = _kill_filters(s, args)
    for target in targets:
        if target is s:
            s.close_after_reply = True
        else:
            target.close()
    return OK if len(args) == 1 else len(targets)


@command("client", -2, "admin")
def client(s: Session, argv: list[bytes]) -> Any:
    sub = argv[1].upper()
    args = argv[2:]
    now = s.engine.keyspace.clock.now_ms()
    if sub == b"ID" and not args:
        return s.id
    if sub == b"GETNAME" and not args:
        return s.name or None
    if sub == b"SETNAME" and len(args) == 1:
        set_client_name(s, args[0])
        return OK
    if sub == b"INFO" and not args:
        return _text(s, describe(s, now) + b"\n")
    if sub == b"LIST":
        sessions = list(s.engine.sessions.values())
        if len(args) >= 2 and args[0].upper() == b"TYPE" and len(args) == 2:
            sessions = [c for c in sessions if _client_type(c) == args[1].lower()]
        elif args and args[0].upper() == b"ID" and len(args) >= 2:
            wanted = {parse_int(a) for a in args[1:]}
            sessions = [c for c in sessions if c.id in wanted]
        elif args:
            raise ReplyError(SYNTAX)
        return _text(s, b"".join(describe(c, now) + b"\n" for c in sessions))
    if sub == b"KILL" and args:
        return _kill(s, args)
    if sub in (b"ID", b"GETNAME", b"SETNAME", b"INFO", b"KILL"):
        raise ReplyError(
            f"ERR wrong number of arguments for 'client|{sub.lower().decode()}' command"
        )
    raise ReplyError(
        f"ERR unknown subcommand '{argv[1].decode('utf-8', 'replace')}'. "
        "Try CLIENT HELP."
    )
