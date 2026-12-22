# SPDX-License-Identifier: Apache-2.0
"""Connection commands: PING, ECHO, QUIT, SELECT, AUTH, HELLO and RESET.

There is a single ``default`` user whose password is ``requirepass``;
passwords are compared in constant time. HELLO switches the session's
protocol before its reply is encoded, so the reply itself is already in
the new protocol, as clients expect.
"""

from __future__ import annotations

import hmac
from typing import Any

from ..errors import SYNTAX, parse_int
from ..info import COMPAT_VERSION
from ..registry import command
from ..resp import OK, ReplyError, SimpleString
from ..session import Session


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


_WRONGPASS = "WRONGPASS invalid username-password pair or user is disabled."


def check_password(s: Session, username: bytes, password: bytes) -> None:
    """Authenticate ``s`` as the default user or raise WRONGPASS."""
    required = s.engine.config.requirepass.encode()
    if username != b"default" or not hmac.compare_digest(password, required):
        raise ReplyError(_WRONGPASS)
    s.authenticated = True


@command("auth", -2, "noauth fast")
def auth(s: Session, argv: list[bytes]) -> Any:
    if len(argv) > 3:
        raise ReplyError(SYNTAX)
    if not s.engine.config.requirepass and len(argv) == 2:
        raise ReplyError(
            "ERR AUTH <password> called without any password configured for the "
            "default user. Are you sure your configuration is correct?"
        )
    username = argv[1] if len(argv) == 3 else b"default"
    check_password(s, username, argv[-1])
    return OK


def valid_client_name(name: bytes) -> bool:
    return all(0x21 <= c <= 0x7E for c in name)


def set_client_name(s: Session, name: bytes) -> None:
    if not valid_client_name(name):
        raise ReplyError(
            "ERR Client names cannot contain spaces, newlines or special characters."
        )
    s.name = name


@command("hello", -1, "noauth fast")
def hello(s: Session, argv: list[bytes]) -> Any:
    protocol = s.protocol
    if len(argv) >= 2:
        try:
            protocol = parse_int(argv[1])
        except ReplyError:
            raise ReplyError(
                "ERR Protocol version is not an integer or out of range"
            ) from None
        if protocol not in (2, 3):
            raise ReplyError("NOPROTO unsupported protocol version")
    credentials: tuple[bytes, bytes] | None = None
    name: bytes | None = None
    i = 2
    while i < len(argv):
        opt = argv[i].upper()
        if opt == b"AUTH" and i + 2 < len(argv):
            credentials = (argv[i + 1], argv[i + 2])
            i += 3
        elif opt == b"SETNAME" and i + 1 < len(argv):
            name = argv[i + 1]
            i += 2
        else:
            raise ReplyError(f"ERR Syntax error in HELLO option '{argv[i].decode()}'")
    if credentials is not None:
        check_password(s, *credentials)
    if not s.authenticated:
        raise ReplyError(
            "NOAUTH HELLO must be called with the client already authenticated, "
            "otherwise the HELLO <proto> AUTH <user> <pass> option can be used to "
            "authenticate the client and select the RESP protocol version at the "
            "same time"
        )
    if name is not None:
        set_client_name(s, name)
    s.protocol = protocol
    return {
        b"server": b"shardnet-kv",
        b"version": COMPAT_VERSION.encode(),
        b"proto": protocol,
        b"id": s.id,
        b"mode": b"standalone",
        b"role": b"master",
        b"modules": [],
    }


@command("reset", 1, "noauth pubsub tx fast")
def reset(s: Session, argv: list[bytes]) -> Any:
    engine = s.engine
    engine.end_transaction(s)
    engine.pubsub.drop(s)
    s.db_index = 0
    s.protocol = 2
    s.name = b""
    s.authenticated = not engine.config.requirepass
    return SimpleString(b"RESET")
