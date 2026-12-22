# SPDX-License-Identifier: Apache-2.0
"""Hash commands on :class:`~shardnet.kv.containers.HashValue`.

HGETALL returns a map, which RESP3 clients receive as a real map and
RESP2 clients as the familiar flat field/value array. HINCRBYFLOAT
propagates the resulting value as HSET so replay is exact.
"""

from __future__ import annotations

import math
from typing import Any

from ..containers import HashValue
from ..errors import I64_MAX, I64_MIN, parse_float, parse_int
from ..registry import command
from ..resp import OK, ReplyError
from ..session import Session
from .keys import parse_scan_args, scan_command
from .strings import format_human


def _hash(s: Session, key: bytes) -> HashValue | None:
    return s.db.get(key, HashValue)


def _hash_for_write(s: Session, key: bytes) -> HashValue:
    value = s.db.get_for_write(key, HashValue)
    if value is None:
        value = HashValue()
        s.db.set(key, value)
    return value


def _field_pairs(argv: list[bytes]) -> list[tuple[bytes, bytes]]:
    if len(argv) % 2 != 0:
        raise ReplyError(
            f"ERR wrong number of arguments for '{argv[0].decode().lower()}' command"
        )
    return list(zip(argv[2::2], argv[3::2], strict=True))


@command("hset", -4, "write denyoom fast", keys=(1, 1, 1))
def hset(s: Session, argv: list[bytes]) -> Any:
    pairs = _field_pairs(argv)
    h = _hash_for_write(s, argv[1])
    added = 0
    for field, value in pairs:
        added += field not in h
        h[field] = value
    s.db.modified(argv[1])
    return added


@command("hmset", -4, "write denyoom fast", keys=(1, 1, 1))
def hmset(s: Session, argv: list[bytes]) -> Any:
    hset(s, argv)
    return OK


@command("hsetnx", 4, "write denyoom fast", keys=(1, 1, 1))
def hsetnx(s: Session, argv: list[bytes]) -> Any:
    current = _hash(s, argv[1])
    if current is not None and argv[2] in current:
        return 0
    _hash_for_write(s, argv[1])[argv[2]] = argv[3]
    s.db.modified(argv[1])
    return 1


@command("hget", 3, "readonly fast", keys=(1, 1, 1))
def hget(s: Session, argv: list[bytes]) -> Any:
    h = _hash(s, argv[1])
    return None if h is None else h.get(argv[2])


@command("hmget", -3, "readonly fast", keys=(1, 1, 1))
def hmget(s: Session, argv: list[bytes]) -> Any:
    h = _hash(s, argv[1])
    return [None if h is None else h.get(f) for f in argv[2:]]


@command("hdel", -3, "write fast", keys=(1, 1, 1))
def hdel(s: Session, argv: list[bytes]) -> Any:
    h = s.db.get_for_write(argv[1], HashValue)
    if h is None:
        return 0
    removed = 0
    for field in argv[2:]:
        if field in h:
            h.pop(field)
            removed += 1
    if removed:
        s.db.modified(argv[1])
        s.db.delete_if_empty(argv[1], h)
    return removed


@command("hgetall", 2, "readonly", keys=(1, 1, 1))
def hgetall(s: Session, argv: list[bytes]) -> Any:
    h = _hash(s, argv[1])
    return {} if h is None else dict(h.items())


@command("hlen", 2, "readonly fast", keys=(1, 1, 1))
def hlen(s: Session, argv: list[bytes]) -> Any:
    h = _hash(s, argv[1])
    return 0 if h is None else len(h)


@command("hexists", 3, "readonly fast", keys=(1, 1, 1))
def hexists(s: Session, argv: list[bytes]) -> Any:
    h = _hash(s, argv[1])
    return int(h is not None and argv[2] in h)


@command("hkeys", 2, "readonly", keys=(1, 1, 1))
def hkeys(s: Session, argv: list[bytes]) -> Any:
    h = _hash(s, argv[1])
    return [] if h is None else h.keys()


@command("hvals", 2, "readonly", keys=(1, 1, 1))
def hvals(s: Session, argv: list[bytes]) -> Any:
    h = _hash(s, argv[1])
    return [] if h is None else h.values()


@command("hstrlen", 3, "readonly fast", keys=(1, 1, 1))
def hstrlen(s: Session, argv: list[bytes]) -> Any:
    h = _hash(s, argv[1])
    value = None if h is None else h.get(argv[2])
    return 0 if value is None else len(value)


@command("hincrby", 4, "write denyoom fast", keys=(1, 1, 1))
def hincrby(s: Session, argv: list[bytes]) -> Any:
    delta = parse_int(argv[3])
    h = _hash_for_write(s, argv[1])
    current = h.get(argv[2])
    base = (
        0 if current is None else parse_int(current, "ERR hash value is not an integer")
    )
    result = base + delta
    if not I64_MIN <= result <= I64_MAX:
        raise ReplyError("ERR increment or decrement would overflow")
    h[argv[2]] = b"%d" % result
    s.db.modified(argv[1])
    return result


@command("hincrbyfloat", 4, "write denyoom fast", keys=(1, 1, 1))
def hincrbyfloat(s: Session, argv: list[bytes]) -> Any:
    delta = parse_float(argv[3])
    existing = _hash(s, argv[1])
    current = None if existing is None else existing.get(argv[2])
    base = (
        0.0
        if current is None
        else parse_float(current, "ERR hash value is not a float")
    )
    result = base + delta
    if math.isnan(result) or math.isinf(result):
        raise ReplyError("ERR increment would produce NaN or Infinity")
    text = format_human(result)
    _hash_for_write(s, argv[1])[argv[2]] = text
    s.db.modified(argv[1])
    s.engine.propagate_as([b"HSET", argv[1], argv[2], text])
    return text


@command("hscan", -3, "readonly", keys=(1, 1, 1))
def hscan(s: Session, argv: list[bytes]) -> Any:
    novalues = len(argv) > 3 and argv[-1].upper() == b"NOVALUES"
    args = argv[:-1] if novalues else argv
    cursor, count, match, _ = parse_scan_args(args, 2, allow_type=False)
    h = _hash(s, argv[1])
    if h is None:
        return [b"0", []]
    cursor, batch = scan_command(h, cursor, count)
    out: list[bytes] = []
    for field, value in batch:
        if match is None or match(field):
            out.append(field)
            if not novalues:
                out.append(value)
    return [b"%d" % cursor, out]
