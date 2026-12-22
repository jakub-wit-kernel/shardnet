# SPDX-License-Identifier: Apache-2.0
"""Generic key commands: deletion, TTLs, KEYS/SCAN, renames, databases.

Expiry commands accept relative or absolute times but always propagate
PEXPIREAT with an absolute millisecond time, and an expiry already in
the past deletes the key and propagates a DEL instead, as Redis does.

SCAN walks the database's :class:`~shardnet.kv.table.ScanTable` with its
reversed-bit cursor; :func:`scan_command` is shared with HSCAN, SSCAN and
ZSCAN, which walk the container tables the same way.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Final

from ..db import Database, Value, type_name
from ..errors import I64_MAX, I64_MIN, NO_SUCH_KEY, SYNTAX, parse_int
from ..glob import compile_glob
from ..registry import command
from ..resp import OK, ReplyError, SimpleString
from ..session import Session
from ..table import ScanTable

__all__ = ["copy_value", "parse_scan_args", "scan_command"]

_MAX_CURSOR: Final = 2**64 - 1


def copy_value(value: Value) -> Value:
    """A deep copy of a stored value (strings are immutable already)."""
    return value if isinstance(value, bytes) else value.copy()


@command("del", -2, "write", keys=(1, -1, 1))
def del_(s: Session, argv: list[bytes]) -> Any:
    return sum(s.db.delete(key) for key in argv[1:])


@command("unlink", -2, "write fast", keys=(1, -1, 1))
def unlink(s: Session, argv: list[bytes]) -> Any:
    return sum(s.db.delete(key) for key in argv[1:])


@command("exists", -2, "readonly fast", keys=(1, -1, 1))
def exists(s: Session, argv: list[bytes]) -> Any:
    return sum(s.db.exists(key) for key in argv[1:])


@command("touch", -2, "readonly fast", keys=(1, -1, 1))
def touch(s: Session, argv: list[bytes]) -> Any:
    return sum(s.db.lookup(key) is not None for key in argv[1:])


@command("type", 2, "readonly fast", keys=(1, 1, 1))
def type_(s: Session, argv: list[bytes]) -> Any:
    entry = s.db.lookup(argv[1], touch=False)
    return SimpleString(b"none" if entry is None else type_name(entry.value).encode())


# -- expiry ---------------------------------------------------------------


def _expire(s: Session, argv: list[bytes], unit_ms: int, absolute: bool) -> int:
    name = argv[0].decode().lower()
    key = argv[1]
    value = parse_int(argv[2])
    flags: set[bytes] = set()
    for arg in argv[3:]:
        opt = arg.upper()
        if opt not in (b"NX", b"XX", b"GT", b"LT"):
            raise ReplyError(f"ERR Unsupported option {arg.decode('utf-8', 'replace')}")
        flags.add(opt)
    if b"NX" in flags and flags & {b"XX", b"GT", b"LT"}:
        raise ReplyError(
            "ERR NX and XX, GT or LT options at the same time are not compatible"
        )
    if {b"GT", b"LT"} <= flags:
        raise ReplyError("ERR GT and LT options at the same time are not compatible")
    invalid = ReplyError(f"ERR invalid expire time in '{name}' command")
    if value > I64_MAX // unit_ms or value < I64_MIN // unit_ms:
        raise invalid
    db = s.db
    now = db.ks.now()
    when = value * unit_ms
    if not absolute:
        if when > I64_MAX - now:
            raise invalid
        when += now
    if not db.exists(key):
        return 0
    current = db.get_expire(key)  # None means "never", i.e. infinite
    if b"NX" in flags and current is not None:
        return 0
    if b"XX" in flags and current is None:
        return 0
    if b"GT" in flags and (current is None or when <= current):
        return 0
    if b"LT" in flags and current is not None and when >= current:
        return 0
    if when <= now:
        db.delete(key)
        s.engine.propagate_as([b"DEL", key])
        return 1
    db.set_expire(key, when)
    s.engine.propagate_as([b"PEXPIREAT", key, b"%d" % when])
    return 1


@command("expire", -3, "write fast", keys=(1, 1, 1))
def expire(s: Session, argv: list[bytes]) -> Any:
    return _expire(s, argv, 1000, absolute=False)


@command("pexpire", -3, "write fast", keys=(1, 1, 1))
def pexpire(s: Session, argv: list[bytes]) -> Any:
    return _expire(s, argv, 1, absolute=False)


@command("expireat", -3, "write fast", keys=(1, 1, 1))
def expireat(s: Session, argv: list[bytes]) -> Any:
    return _expire(s, argv, 1000, absolute=True)


@command("pexpireat", -3, "write fast", keys=(1, 1, 1))
def pexpireat(s: Session, argv: list[bytes]) -> Any:
    return _expire(s, argv, 1, absolute=True)


def _ttl(s: Session, key: bytes, *, relative: bool, unit_ms: int) -> int:
    if not s.db.exists(key):
        return -2
    when = s.db.get_expire(key)
    if when is None:
        return -1
    if not relative:
        return when // unit_ms
    left = max(0, when - s.db.ks.now())
    return (left + unit_ms // 2) // unit_ms


@command("ttl", 2, "readonly fast", keys=(1, 1, 1))
def ttl(s: Session, argv: list[bytes]) -> Any:
    return _ttl(s, argv[1], relative=True, unit_ms=1000)


@command("pttl", 2, "readonly fast", keys=(1, 1, 1))
def pttl(s: Session, argv: list[bytes]) -> Any:
    return _ttl(s, argv[1], relative=True, unit_ms=1)


@command("expiretime", 2, "readonly fast", keys=(1, 1, 1))
def expiretime(s: Session, argv: list[bytes]) -> Any:
    return _ttl(s, argv[1], relative=False, unit_ms=1000)


@command("pexpiretime", 2, "readonly fast", keys=(1, 1, 1))
def pexpiretime(s: Session, argv: list[bytes]) -> Any:
    return _ttl(s, argv[1], relative=False, unit_ms=1)


@command("persist", 2, "write fast", keys=(1, 1, 1))
def persist(s: Session, argv: list[bytes]) -> Any:
    if not s.db.exists(argv[1]):
        return 0
    return int(s.db.persist(argv[1]))


# -- iteration --------------------------------------------------------------


@command("keys", 2, "readonly", keys=(0, 0, 0))
def keys(s: Session, argv: list[bytes]) -> Any:
    db = s.db
    match = compile_glob(argv[1])
    return [k for k in db.data if match(k) and not db.is_expired(k)]


def parse_scan_args(
    argv: list[bytes], start: int, *, allow_type: bool
) -> tuple[int, int, Callable[[bytes], bool] | None, str | None]:
    """Cursor, COUNT, MATCH predicate and TYPE filter of a *SCAN command."""
    cursor_arg = argv[start]
    if not cursor_arg.isdigit() or int(cursor_arg) > _MAX_CURSOR:
        raise ReplyError("ERR invalid cursor")
    cursor = int(cursor_arg)
    count = 10
    match: Callable[[bytes], bool] | None = None
    kind: str | None = None
    i = start + 1
    while i < len(argv):
        opt = argv[i].upper()
        if i + 1 >= len(argv):
            raise ReplyError(SYNTAX)
        if opt == b"COUNT":
            count = parse_int(argv[i + 1])
            if count < 1:
                raise ReplyError(SYNTAX)
        elif opt == b"MATCH":
            pattern = argv[i + 1]
            match = None if pattern == b"*" else compile_glob(pattern)
        elif opt == b"TYPE" and allow_type:
            kind = argv[i + 1].decode("utf-8", "replace").lower()
        else:
            raise ReplyError(SYNTAX)
        i += 2
    return cursor, count, match, kind


def scan_command(
    table: ScanTable[Any], cursor: int, count: int
) -> tuple[int, list[tuple[bytes, Any]]]:
    """Walk buckets until ``count`` entries were seen or the scan ends.

    At most ``10 * count`` buckets are visited per call, so a sparse
    table cannot make one SCAN call arbitrarily slow.
    """
    batch: list[tuple[bytes, Any]] = []
    for _ in range(10 * count):
        cursor = table.scan(cursor, lambda k, v: batch.append((k, v)))
        if cursor == 0 or len(batch) >= count:
            break
    return cursor, batch


@command("scan", -2, "readonly", keys=(0, 0, 0))
def scan(s: Session, argv: list[bytes]) -> Any:
    cursor, count, match, kind = parse_scan_args(argv, 1, allow_type=True)
    db = s.db
    cursor, batch = scan_command(db.data, cursor, count)
    out: list[bytes] = []
    # Filtering happens after the walk: expiring keys mutates the table.
    for key, entry in batch:
        if db.expire_if_needed(key):
            continue
        if match is not None and not match(key):
            continue
        if kind is not None and type_name(entry.value) != kind:
            continue
        out.append(key)
    return [b"%d" % cursor, out]


@command("randomkey", 1, "readonly", keys=(0, 0, 0))
def randomkey(s: Session, argv: list[bytes]) -> Any:
    return s.db.random_key()


@command("dbsize", 1, "readonly fast", keys=(0, 0, 0))
def dbsize(s: Session, argv: list[bytes]) -> Any:
    return len(s.db)


# -- renames and copies -------------------------------------------------------


def _move(db: Database, src: bytes, dst: bytes) -> None:
    entry = db.lookup(src, touch=False)
    if entry is None:
        raise ReplyError(NO_SUCH_KEY)
    when = db.get_expire(src)
    value = entry.value
    db.delete(src)
    db.set(dst, value)
    if when is not None:
        db.set_expire(dst, when)


@command("rename", 3, "write", keys=(1, 2, 1))
def rename(s: Session, argv: list[bytes]) -> Any:
    src, dst = argv[1], argv[2]
    if not s.db.exists(src):
        raise ReplyError(NO_SUCH_KEY)
    if src != dst:
        _move(s.db, src, dst)
    return OK


@command("renamenx", 3, "write fast", keys=(1, 2, 1))
def renamenx(s: Session, argv: list[bytes]) -> Any:
    src, dst = argv[1], argv[2]
    if not s.db.exists(src):
        raise ReplyError(NO_SUCH_KEY)
    if src == dst or s.db.exists(dst):
        return 0
    _move(s.db, src, dst)
    return 1


def _db_arg(
    s: Session, arg: bytes, invalid: str = "ERR value is not an integer or out of range"
) -> Database:
    try:
        index = parse_int(arg)
    except ReplyError:
        raise ReplyError(invalid) from None
    if not 0 <= index < len(s.engine.keyspace.dbs):
        raise ReplyError("ERR DB index is out of range")
    return s.engine.keyspace.dbs[index]


@command("move", 3, "write fast", keys=(1, 1, 1))
def move(s: Session, argv: list[bytes]) -> Any:
    key = argv[1]
    target = _db_arg(s, argv[2])
    if target is s.db:
        raise ReplyError("ERR source and destination objects are the same")
    entry = s.db.lookup(key, touch=False)
    if entry is None or target.exists(key):
        return 0
    when = s.db.get_expire(key)
    s.db.delete(key)
    target.set(key, entry.value)
    if when is not None:
        target.set_expire(key, when)
    return 1


@command("swapdb", 3, "write fast")
def swapdb(s: Session, argv: list[bytes]) -> Any:
    a = _db_arg(s, argv[1], "ERR invalid first DB index")
    b = _db_arg(s, argv[2], "ERR invalid second DB index")
    if a is not b:
        s.engine.keyspace.swap(a, b)
    return OK


@command("copy", -3, "write denyoom", keys=(1, 2, 1))
def copy(s: Session, argv: list[bytes]) -> Any:
    src, dst = argv[1], argv[2]
    target = s.db
    replace = False
    i = 3
    while i < len(argv):
        opt = argv[i].upper()
        if opt == b"REPLACE":
            replace = True
            i += 1
        elif opt == b"DB" and i + 1 < len(argv):
            target = _db_arg(s, argv[i + 1])
            i += 2
        else:
            raise ReplyError(SYNTAX)
    if src == dst and target is s.db:
        raise ReplyError("ERR source and destination objects are the same")
    entry = s.db.lookup(src, touch=False)
    if entry is None:
        return 0
    if target.exists(dst) and not replace:
        return 0
    when = s.db.get_expire(src)
    target.set(dst, copy_value(entry.value))
    if when is not None:
        target.set_expire(dst, when)
    return 1


# -- whole databases ------------------------------------------------------------


def _flush_mode(argv: list[bytes]) -> None:
    if len(argv) > 2 or (len(argv) == 2 and argv[1].upper() not in (b"ASYNC", b"SYNC")):
        raise ReplyError(SYNTAX)


@command("flushdb", -1, "write", keys=(0, 0, 0))
def flushdb(s: Session, argv: list[bytes]) -> Any:
    _flush_mode(argv)
    s.db.flush()
    s.engine.propagate_as([b"FLUSHDB"])
    return OK


@command("flushall", -1, "write", keys=(0, 0, 0))
def flushall(s: Session, argv: list[bytes]) -> Any:
    _flush_mode(argv)
    s.engine.keyspace.flush_all()
    s.engine.propagate_as([b"FLUSHALL"])
    return OK
