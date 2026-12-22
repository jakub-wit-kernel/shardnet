# SPDX-License-Identifier: Apache-2.0
"""Set commands on :class:`~shardnet.kv.containers.SetValue`.

Membership replies are RESP3 sets, so RESP3 clients receive ``~`` and
RESP2 clients a plain array. SPOP picks members at random, so it is
propagated as the deterministic SREM of what it actually removed.
"""

from __future__ import annotations

from typing import Any

from ..containers import SetValue
from ..errors import I64_MIN, parse_int
from ..registry import command
from ..resp import ReplyError, RespSet
from ..session import Session
from .keys import parse_scan_args, scan_command

_OUT_OF_RANGE = "ERR value is out of range, must be positive"


def _set(s: Session, key: bytes) -> SetValue | None:
    return s.db.get(key, SetValue)


def _members(s: Session, key: bytes) -> list[bytes]:
    value = _set(s, key)
    return [] if value is None else value.keys()


@command("sadd", -3, "write denyoom fast", keys=(1, 1, 1))
def sadd(s: Session, argv: list[bytes]) -> Any:
    value = s.db.get_for_write(argv[1], SetValue)
    if value is None:
        value = SetValue()
        s.db.set(argv[1], value)
    added = sum(value.add(m) for m in argv[2:])
    if added:
        s.db.modified(argv[1])
    return added


@command("srem", -3, "write fast", keys=(1, 1, 1))
def srem(s: Session, argv: list[bytes]) -> Any:
    value = s.db.get_for_write(argv[1], SetValue)
    if value is None:
        return 0
    removed = sum(value.discard(m) for m in argv[2:])
    if removed:
        s.db.modified(argv[1])
        s.db.delete_if_empty(argv[1], value)
    return removed


@command("smembers", 2, "readonly", keys=(1, 1, 1))
def smembers(s: Session, argv: list[bytes]) -> Any:
    return RespSet(_members(s, argv[1]))


@command("sismember", 3, "readonly fast", keys=(1, 1, 1))
def sismember(s: Session, argv: list[bytes]) -> Any:
    value = _set(s, argv[1])
    return int(value is not None and argv[2] in value)


@command("smismember", -3, "readonly fast", keys=(1, 1, 1))
def smismember(s: Session, argv: list[bytes]) -> Any:
    value = _set(s, argv[1])
    return [int(value is not None and m in value) for m in argv[2:]]


@command("scard", 2, "readonly fast", keys=(1, 1, 1))
def scard(s: Session, argv: list[bytes]) -> Any:
    value = _set(s, argv[1])
    return 0 if value is None else len(value)


def _algebra(s: Session, op: str, keys: list[bytes]) -> list[bytes]:
    # Type-check every key first: Redis reports WRONGTYPE even when an
    # earlier key is missing and the result is already known to be empty.
    sets = [_set(s, k) for k in keys]
    first = sets[0]
    if op == "inter":
        if any(x is None for x in sets):
            return []
        ordered = sorted((x for x in sets if x is not None), key=len)
        smallest, others = ordered[0], ordered[1:]
        return [m for m in smallest if all(m in o for o in others)]
    if op == "union":
        seen: dict[bytes, None] = {}
        for x in sets:
            if x is not None:
                seen.update(dict.fromkeys(x.keys()))
        return list(seen)
    if first is None:
        return []
    others = [x for x in sets[1:] if x is not None]
    return [m for m in first if not any(m in o for o in others)]


def _store(s: Session, dst: bytes, members: list[bytes]) -> int:
    if members:
        s.db.set(dst, SetValue(members))
    else:
        s.db.delete(dst)
    return len(members)


@command("sinter", -2, "readonly", keys=(1, -1, 1))
def sinter(s: Session, argv: list[bytes]) -> Any:
    return RespSet(_algebra(s, "inter", argv[1:]))


@command("sunion", -2, "readonly", keys=(1, -1, 1))
def sunion(s: Session, argv: list[bytes]) -> Any:
    return RespSet(_algebra(s, "union", argv[1:]))


@command("sdiff", -2, "readonly", keys=(1, -1, 1))
def sdiff(s: Session, argv: list[bytes]) -> Any:
    return RespSet(_algebra(s, "diff", argv[1:]))


@command("sinterstore", -3, "write denyoom", keys=(1, -1, 1))
def sinterstore(s: Session, argv: list[bytes]) -> Any:
    return _store(s, argv[1], _algebra(s, "inter", argv[2:]))


@command("sunionstore", -3, "write denyoom", keys=(1, -1, 1))
def sunionstore(s: Session, argv: list[bytes]) -> Any:
    return _store(s, argv[1], _algebra(s, "union", argv[2:]))


@command("sdiffstore", -3, "write denyoom", keys=(1, -1, 1))
def sdiffstore(s: Session, argv: list[bytes]) -> Any:
    return _store(s, argv[1], _algebra(s, "diff", argv[2:]))


@command("spop", -2, "write fast", keys=(1, 1, 1))
def spop(s: Session, argv: list[bytes]) -> Any:
    if len(argv) > 3:
        raise ReplyError("ERR syntax error")
    count: int | None = None
    if len(argv) == 3:
        count = parse_int(argv[2])
        if count < 0:
            raise ReplyError(_OUT_OF_RANGE)
    key = argv[1]
    value = s.db.get_for_write(key, SetValue)
    if value is None:
        return None if count is None else []
    if count is None:
        member = value.random_key()
        popped = [] if member is None else [member]
    elif count >= len(value):
        popped = value.keys()
    else:
        popped = s.engine.keyspace.rng.sample(value.keys(), count)
    for member in popped:
        value.discard(member)
    if popped:
        s.db.modified(key)
        s.db.delete_if_empty(key, value)
        s.engine.propagate_as([b"SREM", key, *popped])
    if count is None:
        return popped[0] if popped else None
    return RespSet(popped)


@command("srandmember", -2, "readonly", keys=(1, 1, 1))
def srandmember(s: Session, argv: list[bytes]) -> Any:
    if len(argv) > 3:
        raise ReplyError("ERR syntax error")
    value = _set(s, argv[1])
    if len(argv) == 2:
        return None if value is None else value.random_key()
    count = parse_int(argv[2])
    if count == I64_MIN:
        raise ReplyError("ERR value is out of range")
    if value is None or count == 0:
        return []
    rng = s.engine.keyspace.rng
    members = value.keys()
    if count < 0:
        return [members[rng.randrange(len(members))] for _ in range(-count)]
    if count >= len(members):
        return members
    return rng.sample(members, count)


@command("smove", 4, "write fast", keys=(1, 2, 1))
def smove(s: Session, argv: list[bytes]) -> Any:
    src, dst, member = argv[1], argv[2], argv[3]
    source = s.db.get_for_write(src, SetValue)
    target = s.db.get_for_write(dst, SetValue)
    if source is None or member not in source:
        return 0
    if src == dst:
        return 1
    source.discard(member)
    s.db.modified(src)
    s.db.delete_if_empty(src, source)
    if target is None:
        target = SetValue()
        s.db.set(dst, target)
    target.add(member)
    s.db.modified(dst)
    return 1


@command("sscan", -3, "readonly", keys=(1, 1, 1))
def sscan(s: Session, argv: list[bytes]) -> Any:
    cursor, count, match, _ = parse_scan_args(argv, 2, allow_type=False)
    value = _set(s, argv[1])
    if value is None:
        return [b"0", []]
    cursor, batch = scan_command(value, cursor, count)
    return [b"%d" % cursor, [m for m, _ in batch if match is None or match(m)]]
