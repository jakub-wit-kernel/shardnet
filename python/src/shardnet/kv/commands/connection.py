# SPDX-License-Identifier: Apache-2.0
"""Connection commands: PING, ECHO, QUIT and SELECT."""

from __future__ import annotations

from typing import Any

from ..errors import parse_int
from ..registry import command
from ..resp import ReplyError, SimpleString
from ..session import Session

OK = SimpleString(b"OK")


@command("ping", -1, "fast pubsub")
def ping(s: Session, argv: list[bytes]) -> Any:
    if len(argv) > 2:
        raise ReplyError("ERR wrong number of arguments for 'ping' command")
    if s.in_pubsub_mode:
        # Subscribed RESP2 clients get PING replies shaped like messages.
        return [b"pong", argv[1] if len(argv) == 2 else b""]
    return argv[1] if len(argv) == 2 else SimpleString(b"PONG")


@command("echo", 2, "fast")
def echo(s: Session, argv: list[bytes]) -> Any:
    return argv[1]


@command("quit", -1, "noauth pubsub tx fast")
def quit_(s: Session, argv: list[bytes]) -> Any:
    s.close_after_reply = True
    return OK


@command("select", 2, "fast")
def select(s: Session, argv: list[bytes]) -> Any:
    index = parse_int(argv[1])
    if not 0 <= index < len(s.engine.keyspace.dbs):
        raise ReplyError("ERR DB index is out of range")
    s.db_index = index
    return OK
