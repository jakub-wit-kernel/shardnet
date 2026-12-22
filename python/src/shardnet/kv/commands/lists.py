# SPDX-License-Identifier: Apache-2.0
"""List commands on ``collections.deque`` values, including blocking pops.

A deque gives O(1) pushes and pops at both ends, which are the hot list
operations. Positional access in the middle is O(n), as in Redis's
quicklist. A list whose last element is removed is deleted, so an empty
list never exists in the keyspace.

BLPOP, BRPOP, BLMOVE and BRPOPLPUSH answer at once when they can and
are then propagated as their non-blocking forms. Otherwise they register
a :class:`~shardnet.kv.blocking.Waiter`; inside EXEC they never block
and answer as if the timeout had passed.
"""

from __future__ import annotations

import itertools
from collections import deque
from typing import Any

from ..blocking import Waiter
from ..db import Database
from ..errors import INDEX_OUT_OF_RANGE, NO_SUCH_KEY, SYNTAX, parse_int, parse_timeout
from ..registry import BLOCKED, command
from ..resp import NULL_ARRAY, OK, ReplyError
from ..session import Session

__all__ = ["list_move", "list_pop", "list_push", "normalize_range"]

_DIRECTIONS = {True: b"LEFT", False: b"RIGHT"}


def normalize_range(start: int, stop: int, n: int) -> tuple[int, int] | None:
    """Clamp Redis-style inclusive indexes; None when the range is empty."""
    if start < 0:
        start = max(0, n + start)
    if stop < 0:
        stop = n + stop
    stop = min(stop, n - 1)
    if start > stop or start >= n:
        return None
    return start, stop


def list_push(db: Database, key: bytes, values: list[bytes], *, left: bool) -> int:
    """Push onto ``key``, creating the list; returns the new length."""
    items = db.get_for_write(key, deque)
    if items is None:
        items = deque()
        db.set(key, items)
    if left:
        items.extendleft(values)
    else:
        items.extend(values)
    db.modified(key)
    return len(items)


def list_pop(db: Database, key: bytes, *, left: bool) -> bytes | None:
    """Pop one element, deleting the key when it empties."""
    items = db.get_for_write(key, deque)
    if not items:
        return None
    value: bytes = items.popleft() if left else items.pop()
    db.modified(key)
    db.delete_if_empty(key, items)
    return value


def _side(arg: bytes) -> bool:
    side = arg.upper()
    if side not in (b"LEFT", b"RIGHT"):
        raise ReplyError(SYNTAX)
    return side == b"LEFT"


@command("lpush", -3, "write denyoom fast", keys=(1, 1, 1))
def lpush(s: Session, argv: list[bytes]) -> Any:
    return list_push(s.db, argv[1], argv[2:], left=True)


@command("rpush", -3, "write denyoom fast", keys=(1, 1, 1))
def rpush(s: Session, argv: list[bytes]) -> Any:
    return list_push(s.db, argv[1], argv[2:], left=False)


@command("lpushx", -3, "write denyoom fast", keys=(1, 1, 1))
def lpushx(s: Session, argv: list[bytes]) -> Any:
    if s.db.get(argv[1], deque) is None:
        return 0
    return list_push(s.db, argv[1], argv[2:], left=True)


@command("rpushx", -3, "write denyoom fast", keys=(1, 1, 1))
def rpushx(s: Session, argv: list[bytes]) -> Any:
    if s.db.get(argv[1], deque) is None:
        return 0
    return list_push(s.db, argv[1], argv[2:], left=False)


def _pop(s: Session, argv: list[bytes], *, left: bool) -> Any:
    if len(argv) > 3:
        raise ReplyError(SYNTAX)
    key = argv[1]
    if len(argv) == 2:
        return list_pop(s.db, key, left=left)
    count = parse_int(argv[2])
    if count < 0:
        raise ReplyError("ERR value is out of range, must be positive")
    items = s.db.get_for_write(key, deque)
    if items is None:
        return NULL_ARRAY
    popped = [
        items.popleft() if left else items.pop() for _ in range(min(count, len(items)))
    ]
    if popped:
        s.db.modified(key)
        s.db.delete_if_empty(key, items)
    return popped


@command("lpop", -2, "write fast", keys=(1, 1, 1))
def lpop(s: Session, argv: list[bytes]) -> Any:
    return _pop(s, argv, left=True)


@command("rpop", -2, "write fast", keys=(1, 1, 1))
def rpop(s: Session, argv: list[bytes]) -> Any:
    return _pop(s, argv, left=False)


@command("llen", 2, "readonly fast", keys=(1, 1, 1))
def llen(s: Session, argv: list[bytes]) -> Any:
    return len(s.db.get(argv[1], deque) or ())


@command("lrange", 4, "readonly", keys=(1, 1, 1))
def lrange(s: Session, argv: list[bytes]) -> Any:
    start, stop = parse_int(argv[2]), parse_int(argv[3])
    items = s.db.get(argv[1], deque)
    if not items:
        return []
    bounds = normalize_range(start, stop, len(items))
    if bounds is None:
        return []
    return list(itertools.islice(items, bounds[0], bounds[1] + 1))


@command("lindex", 3, "readonly", keys=(1, 1, 1))
def lindex(s: Session, argv: list[bytes]) -> Any:
    index = parse_int(argv[2])
    items = s.db.get(argv[1], deque)
    if items is None:
        return None
    if index < 0:
        index += len(items)
    return items[index] if 0 <= index < len(items) else None


@command("lset", 4, "write denyoom", keys=(1, 1, 1))
def lset(s: Session, argv: list[bytes]) -> Any:
    index = parse_int(argv[2])
    items = s.db.get_for_write(argv[1], deque)
    if items is None:
        raise ReplyError(NO_SUCH_KEY)
    if index < 0:
        index += len(items)
    if not 0 <= index < len(items):
        raise ReplyError(INDEX_OUT_OF_RANGE)
    items[index] = argv[3]
    s.db.modified(argv[1])
    return OK


@command("lrem", 4, "write", keys=(1, 1, 1))
def lrem(s: Session, argv: list[bytes]) -> Any:
    count = parse_int(argv[2])
    element = argv[3]
    items = s.db.get_for_write(argv[1], deque)
    if items is None:
        return 0
    limit = abs(count) or len(items)
    order = reversed(items) if count < 0 else iter(items)
    kept: list[bytes] = []
    removed = 0
    for item in order:
        if removed < limit and item == element:
            removed += 1
        else:
            kept.append(item)
    if removed:
        if count < 0:
            kept.reverse()
        items.clear()
        items.extend(kept)
        s.db.modified(argv[1])
        s.db.delete_if_empty(argv[1], items)
    return removed


@command("ltrim", 4, "write", keys=(1, 1, 1))
def ltrim(s: Session, argv: list[bytes]) -> Any:
    start, stop = parse_int(argv[2]), parse_int(argv[3])
    items = s.db.get_for_write(argv[1], deque)
    if items is None:
        return OK
    bounds = normalize_range(start, stop, len(items))
    if bounds is None:
        items.clear()
    else:
        for _ in range(bounds[0]):
            items.popleft()
        for _ in range(len(items) - (bounds[1] - bounds[0] + 1)):
            items.pop()
    s.db.modified(argv[1])
    s.db.delete_if_empty(argv[1], items)
    return OK


@command("linsert", 5, "write denyoom", keys=(1, 1, 1))
def linsert(s: Session, argv: list[bytes]) -> Any:
    where = argv[2].upper()
    if where not in (b"BEFORE", b"AFTER"):
        raise ReplyError(SYNTAX)
    items = s.db.get_for_write(argv[1], deque)
    if items is None:
        return 0
    try:
        index = items.index(argv[3])
    except ValueError:
        return -1
    items.insert(index if where == b"BEFORE" else index + 1, argv[4])
    s.db.modified(argv[1])
    return len(items)


@command("lpos", -3, "readonly", keys=(1, 1, 1))
def lpos(s: Session, argv: list[bytes]) -> Any:
    rank, count, maxlen = 1, None, 0
    i = 3
    while i < len(argv):
        opt = argv[i].upper()
        if i + 1 >= len(argv):
            raise ReplyError(SYNTAX)
        value = parse_int(argv[i + 1])
        if opt == b"RANK":
            if value == 0:
                raise ReplyError(
                    "ERR RANK can't be zero: use 1 to start from the first match, "
                    "2 from the second ... or use negative to start from the end "
                    "of the list"
                )
            rank = value
        elif opt == b"COUNT":
            if value < 0:
                raise ReplyError("ERR COUNT can't be negative")
            count = value
        elif opt == b"MAXLEN":
            if value < 0:
                raise ReplyError("ERR MAXLEN can't be negative")
            maxlen = value
        else:
            raise ReplyError(SYNTAX)
        i += 2
    items = s.db.get(argv[1], deque)
    if items is None:
        return None if count is None else []
    n = len(items)
    indexes = range(n - 1, -1, -1) if rank < 0 else range(n)
    order = reversed(items) if rank < 0 else iter(items)
    if maxlen:
        order = itertools.islice(order, maxlen)
    skip = abs(rank) - 1
    wanted = 1 if count is None else count or n
    found: list[int] = []
    for index, item in zip(indexes, order, strict=False):
        if item != argv[2]:
            continue
        if skip:
            skip -= 1
            continue
        found.append(index)
        if len(found) >= wanted:
            break
    if count is None:
        return found[0] if found else None
    return found


def list_move(
    db: Database, src: bytes, dst: bytes, *, from_left: bool, to_left: bool
) -> bytes | None:
    """Pop from ``src`` and push onto ``dst``; None if ``src`` is empty."""
    items = db.get(src, deque)
    if not items:
        return None
    db.get(dst, deque)  # raises WRONGTYPE before anything changes
    value = list_pop(db, src, left=from_left)
    if value is not None:
        list_push(db, dst, [value], left=to_left)
    return value


@command("lmove", 5, "write denyoom", keys=(1, 2, 1))
def lmove(s: Session, argv: list[bytes]) -> Any:
    from_left, to_left = _side(argv[3]), _side(argv[4])
    return list_move(s.db, argv[1], argv[2], from_left=from_left, to_left=to_left)


@command("rpoplpush", 3, "write denyoom", keys=(1, 2, 1))
def rpoplpush(s: Session, argv: list[bytes]) -> Any:
    return list_move(s.db, argv[1], argv[2], from_left=False, to_left=True)


def _deadline(s: Session, timeout: float) -> int | None:
    return None if timeout == 0 else s.db.ks.now() + round(timeout * 1000)


def _pop_wrap(key: bytes, reply: Any) -> Any:
    # A key that vanished or changed type keeps the client waiting.
    if reply is None or isinstance(reply, ReplyError):
        return None
    return [key, reply]


def _blocking_pop(s: Session, argv: list[bytes], *, left: bool) -> Any:
    keys, timeout = argv[1:-1], parse_timeout(argv[-1])
    name = b"LPOP" if left else b"RPOP"
    for key in keys:
        if s.db.get(key, deque):
            value = list_pop(s.db, key, left=left)
            s.engine.propagate_as([name, key])
            return [key, value]
    if s.engine.in_exec:
        return NULL_ARRAY
    s.engine.blocking.block(
        Waiter(
            session=s,
            db=s.db_index,
            keys=keys,
            deadline_ms=_deadline(s, timeout),
            serve_argv=lambda key: [name, key],
            wrap=_pop_wrap,
            timeout_reply=NULL_ARRAY,
        )
    )
    return BLOCKED


@command("blpop", -3, "write blocking", keys=(1, -2, 1))
def blpop(s: Session, argv: list[bytes]) -> Any:
    return _blocking_pop(s, argv, left=True)


@command("brpop", -3, "write blocking", keys=(1, -2, 1))
def brpop(s: Session, argv: list[bytes]) -> Any:
    return _blocking_pop(s, argv, left=False)


def _blocking_move(
    s: Session,
    src: bytes,
    dst: bytes,
    *,
    from_left: bool,
    to_left: bool,
    timeout: float,
) -> Any:
    lmove_argv = [b"LMOVE", src, dst, _DIRECTIONS[from_left], _DIRECTIONS[to_left]]
    if s.db.get(src, deque):
        value = list_move(s.db, src, dst, from_left=from_left, to_left=to_left)
        s.engine.propagate_as(lmove_argv)
        return value
    if s.engine.in_exec:
        return None
    s.engine.blocking.block(
        Waiter(
            session=s,
            db=s.db_index,
            keys=[src],
            deadline_ms=_deadline(s, timeout),
            serve_argv=lambda _key: lmove_argv,
            # A WRONGTYPE destination is reported to the waiting client.
            wrap=lambda _key, reply: reply,
            timeout_reply=None,
        )
    )
    return BLOCKED


@command("blmove", 6, "write denyoom blocking", keys=(1, 2, 1))
def blmove(s: Session, argv: list[bytes]) -> Any:
    from_left, to_left = _side(argv[3]), _side(argv[4])
    return _blocking_move(
        s,
        argv[1],
        argv[2],
        from_left=from_left,
        to_left=to_left,
        timeout=parse_timeout(argv[5]),
    )


@command("brpoplpush", 4, "write denyoom blocking", keys=(1, 2, 1))
def brpoplpush(s: Session, argv: list[bytes]) -> Any:
    return _blocking_move(
        s,
        argv[1],
        argv[2],
        from_left=False,
        to_left=True,
        timeout=parse_timeout(argv[3]),
    )
