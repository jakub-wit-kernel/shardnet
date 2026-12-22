# SPDX-License-Identifier: Apache-2.0
"""String commands: GET, SET and friends, counters, ranges.

Strings are stored as immutable ``bytes``. Counters are stored as their
decimal text, exactly as Redis exposes them, so GET after INCR returns
the digits. SET and GETEX accept the relative expiry options EX, PX and
EXAT but always propagate an absolute PXAT, so replaying the
append-only file later produces the same expiry instant.
"""

from __future__ import annotations

import math
from decimal import Decimal
from typing import Any, Final

from ..errors import I64_MAX, I64_MIN, NOT_FLOAT, SYNTAX, parse_float, parse_int
from ..registry import command
from ..resp import OK, ReplyError
from ..session import Session

__all__ = ["MAX_STRING", "expire_at_ms", "format_human"]

MAX_STRING: Final = 512 * 1024 * 1024
TOO_BIG: Final = "ERR string exceeds maximum allowed size (proto-max-bulk-len)"

_UNIT_MS: Final = {b"EX": 1000, b"PX": 1, b"EXAT": 1000, b"PXAT": 1}


def expire_at_ms(s: Session, option: bytes, arg: bytes, name: str) -> int:
    """Absolute Unix ms for an EX/PX/EXAT/PXAT option value."""
    value = parse_int(arg)
    scale = _UNIT_MS[option]
    if value <= 0 or value > I64_MAX // scale:
        raise ReplyError(f"ERR invalid expire time in '{name}' command")
    when = value * scale
    if option in (b"EX", b"PX"):
        when += s.db.ks.now()
        if when > I64_MAX:
            raise ReplyError(f"ERR invalid expire time in '{name}' command")
    return when


def format_human(value: float) -> bytes:
    """Decimal text without an exponent, as INCRBYFLOAT stores it."""
    text = repr(value)
    if "e" in text or "E" in text:
        text = format(Decimal(text), "f")
    if text.endswith(".0"):
        text = text[:-2]
    return text.encode()


def get_string(s: Session, key: bytes) -> bytes | None:
    return s.db.get(key, bytes)


@command("get", 2, "readonly fast", keys=(1, 1, 1))
def get(s: Session, argv: list[bytes]) -> Any:
    return get_string(s, argv[1])


@command("set", -3, "write denyoom", keys=(1, 1, 1))
def set_(s: Session, argv: list[bytes]) -> Any:
    key, value = argv[1], argv[2]
    condition: bytes | None = None
    want_old = keep_ttl = False
    expire: int | None = None
    expire_seen = False
    i = 3
    while i < len(argv):
        opt = argv[i].upper()
        if opt in (b"NX", b"XX") and condition is None:
            condition = opt
        elif opt == b"GET" and not want_old:
            want_old = True
        elif opt == b"KEEPTTL" and not expire_seen:
            keep_ttl = expire_seen = True
        elif opt in _UNIT_MS and not expire_seen and i + 1 < len(argv):
            expire = expire_at_ms(s, opt, argv[i + 1], "set")
            expire_seen = True
            i += 1
        else:
            raise ReplyError(SYNTAX)
        i += 1
    db = s.db
    old = db.get(key, bytes) if want_old else None
    exists = old is not None if want_old else db.exists(key)
    if (condition == b"NX" and exists) or (condition == b"XX" and not exists):
        return old
    db.set(key, value, keep_ttl=keep_ttl)
    logged = [b"SET", key, value]
    if expire is not None:
        db.set_expire(key, expire)
        logged += [b"PXAT", b"%d" % expire]
    elif keep_ttl:
        logged.append(b"KEEPTTL")
    s.engine.propagate_as(logged)
    return old if want_old else OK


@command("setnx", 3, "write denyoom fast", keys=(1, 1, 1))
def setnx(s: Session, argv: list[bytes]) -> Any:
    if s.db.exists(argv[1]):
        return 0
    s.db.set(argv[1], argv[2])
    return 1


def _set_with_ttl(s: Session, argv: list[bytes], option: bytes) -> Any:
    when = expire_at_ms(s, option, argv[2], argv[0].decode().lower())
    s.db.set(argv[1], argv[3])
    s.db.set_expire(argv[1], when)
    s.engine.propagate_as([b"SET", argv[1], argv[3], b"PXAT", b"%d" % when])
    return OK


@command("setex", 4, "write denyoom", keys=(1, 1, 1))
def setex(s: Session, argv: list[bytes]) -> Any:
    return _set_with_ttl(s, argv, b"EX")


@command("psetex", 4, "write denyoom", keys=(1, 1, 1))
def psetex(s: Session, argv: list[bytes]) -> Any:
    return _set_with_ttl(s, argv, b"PX")


@command("getset", 3, "write denyoom fast", keys=(1, 1, 1))
def getset(s: Session, argv: list[bytes]) -> Any:
    old = get_string(s, argv[1])
    s.db.set(argv[1], argv[2])
    return old


@command("mget", -2, "readonly fast", keys=(1, -1, 1))
def mget(s: Session, argv: list[bytes]) -> Any:
    out: list[bytes | None] = []
    for key in argv[1:]:
        entry = s.db.lookup(key)
        out.append(entry.value if entry and isinstance(entry.value, bytes) else None)
    return out


def _pairs(argv: list[bytes]) -> list[tuple[bytes, bytes]]:
    if len(argv) % 2 == 0:
        raise ReplyError(
            f"ERR wrong number of arguments for '{argv[0].decode().lower()}' command"
        )
    return list(zip(argv[1::2], argv[2::2], strict=True))


@command("mset", -3, "write denyoom", keys=(1, -1, 2))
def mset(s: Session, argv: list[bytes]) -> Any:
    for key, value in _pairs(argv):
        s.db.set(key, value)
    return OK


@command("msetnx", -3, "write denyoom", keys=(1, -1, 2))
def msetnx(s: Session, argv: list[bytes]) -> Any:
    pairs = _pairs(argv)
    if any(s.db.exists(key) for key, _ in pairs):
        return 0
    for key, value in pairs:
        s.db.set(key, value)
    return 1


def _incr(s: Session, key: bytes, delta: int) -> int:
    current = get_string(s, key)
    base = 0 if current is None else parse_int(current)
    result = base + delta
    if not I64_MIN <= result <= I64_MAX:
        raise ReplyError("ERR increment or decrement would overflow")
    s.db.set(key, b"%d" % result, keep_ttl=True)
    return result


@command("incr", 2, "write denyoom fast", keys=(1, 1, 1))
def incr(s: Session, argv: list[bytes]) -> Any:
    return _incr(s, argv[1], 1)


@command("decr", 2, "write denyoom fast", keys=(1, 1, 1))
def decr(s: Session, argv: list[bytes]) -> Any:
    return _incr(s, argv[1], -1)


@command("incrby", 3, "write denyoom fast", keys=(1, 1, 1))
def incrby(s: Session, argv: list[bytes]) -> Any:
    return _incr(s, argv[1], parse_int(argv[2]))


@command("decrby", 3, "write denyoom fast", keys=(1, 1, 1))
def decrby(s: Session, argv: list[bytes]) -> Any:
    delta = parse_int(argv[2])
    if delta == I64_MIN:
        raise ReplyError("ERR decrement would overflow")
    return _incr(s, argv[1], -delta)


@command("incrbyfloat", 3, "write denyoom fast", keys=(1, 1, 1))
def incrbyfloat(s: Session, argv: list[bytes]) -> Any:
    key = argv[1]
    current = get_string(s, key)
    base = 0.0 if current is None else parse_float(current, NOT_FLOAT)
    result = base + parse_float(argv[2], NOT_FLOAT)
    if math.isnan(result) or math.isinf(result):
        raise ReplyError("ERR increment would produce NaN or Infinity")
    text = format_human(result)
    s.db.set(key, text, keep_ttl=True)
    # Float addition need not replay identically: log the result.
    s.engine.propagate_as([b"SET", key, text, b"KEEPTTL"])
    return text


@command("append", 3, "write denyoom fast", keys=(1, 1, 1))
def append(s: Session, argv: list[bytes]) -> Any:
    current = get_string(s, argv[1]) or b""
    if len(current) + len(argv[2]) > MAX_STRING:
        raise ReplyError(TOO_BIG)
    value = current + argv[2]
    s.db.set(argv[1], value, keep_ttl=True)
    return len(value)


@command("strlen", 2, "readonly fast", keys=(1, 1, 1))
def strlen(s: Session, argv: list[bytes]) -> Any:
    return len(get_string(s, argv[1]) or b"")


@command("getrange", 4, "readonly", keys=(1, 1, 1))
def getrange(s: Session, argv: list[bytes]) -> Any:
    start, end = parse_int(argv[2]), parse_int(argv[3])
    value = get_string(s, argv[1]) or b""
    n = len(value)
    if start < 0 and end < 0 and start > end:
        return b""
    start = max(0, start + n if start < 0 else start)
    end = max(0, end + n if end < 0 else end)
    end = min(end, n - 1)
    if n == 0 or start > end:
        return b""
    return value[start : end + 1]


@command("setrange", 4, "write denyoom", keys=(1, 1, 1))
def setrange(s: Session, argv: list[bytes]) -> Any:
    key, patch = argv[1], argv[3]
    offset = parse_int(argv[2])
    if offset < 0:
        raise ReplyError("ERR offset is out of range")
    current = get_string(s, key)
    if not patch:
        return len(current or b"")
    if offset + len(patch) > MAX_STRING:
        raise ReplyError(TOO_BIG)
    value = current or b""
    if len(value) < offset:
        value += b"\x00" * (offset - len(value))
    value = value[:offset] + patch + value[offset + len(patch) :]
    s.db.set(key, value, keep_ttl=True)
    return len(value)


@command("getdel", 2, "write fast", keys=(1, 1, 1))
def getdel(s: Session, argv: list[bytes]) -> Any:
    value = get_string(s, argv[1])
    if value is not None:
        s.db.delete(argv[1])
    return value


@command("getex", -2, "write fast", keys=(1, 1, 1))
def getex(s: Session, argv: list[bytes]) -> Any:
    key = argv[1]
    expire: int | None = None
    persist = False
    i = 2
    while i < len(argv):
        opt = argv[i].upper()
        if opt in _UNIT_MS and expire is None and not persist and i + 1 < len(argv):
            expire = expire_at_ms(s, opt, argv[i + 1], "getex")
            i += 2
        elif opt == b"PERSIST" and expire is None and not persist:
            persist = True
            i += 1
        else:
            raise ReplyError(SYNTAX)
    value = get_string(s, key)
    if value is None:
        return None
    if expire is not None:
        s.db.set_expire(key, expire)
        s.engine.propagate_as([b"PEXPIREAT", key, b"%d" % expire])
    elif persist:
        s.db.persist(key)
    return value
