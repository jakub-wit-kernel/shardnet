# SPDX-License-Identifier: Apache-2.0
"""Sorted set commands on :class:`~shardnet.kv.zset.ZSet`.

All range commands (ZRANGE in its rank, BYSCORE and BYLEX forms, the
legacy ZRANGEBYSCORE / ZREVRANGE family, counts and range deletions)
are thin front ends over :func:`_select`, which finds the first node of
the range in O(log n) through the skip list and walks from there.
Counts use rank arithmetic instead of walking at all.

Scores are returned as Python floats: RESP3 clients get doubles, RESP2
clients the bulk strings Redis sends. WITHSCORES replies are flat in
RESP2 and lists of [member, score] pairs in RESP3, as in Redis 7.
"""

from __future__ import annotations

import itertools
import math
from collections.abc import Callable, Iterator
from typing import Any, Final

from ..errors import SYNTAX, parse_float, parse_int
from ..registry import command
from ..resp import ReplyError, format_double
from ..session import Session
from ..skiplist import LEX_NEG_INF, LEX_POS_INF, LexRange, ScoreRange, SkipNode
from ..zset import ZSet
from .keys import parse_scan_args, scan_command
from .lists import normalize_range

__all__ = ["parse_lex_range", "parse_score_range"]

_NAN_SCORE: Final = "ERR resulting score is not a number (NaN)"
_OUT_OF_RANGE: Final = "ERR value is out of range, must be positive"


def _zset(s: Session, key: bytes) -> ZSet | None:
    return s.db.get(key, ZSet)


def _score_bound(arg: bytes) -> tuple[float, bool]:
    exclusive = arg.startswith(b"(")
    try:
        return parse_float(arg[1:] if exclusive else arg), exclusive
    except ReplyError:
        raise ReplyError("ERR min or max is not a float") from None


def parse_score_range(lo: bytes, hi: bytes) -> ScoreRange:
    """``(1.5`` is exclusive; ``-inf`` and ``+inf`` are accepted."""
    (lo_v, lo_ex), (hi_v, hi_ex) = _score_bound(lo), _score_bound(hi)
    return ScoreRange(lo_v, hi_v, lo_ex, hi_ex)


def _lex_bound(arg: bytes) -> tuple[Any, bool]:
    if arg == b"-":
        return LEX_NEG_INF, False
    if arg == b"+":
        return LEX_POS_INF, False
    if arg[:1] in (b"(", b"["):
        return arg[1:], arg[:1] == b"("
    raise ReplyError("ERR min or max not valid string range item")


def parse_lex_range(lo: bytes, hi: bytes) -> LexRange:
    """``[a`` is inclusive, ``(a`` exclusive, ``-`` and ``+`` unbounded."""
    (lo_v, lo_ex), (hi_v, hi_ex) = _lex_bound(lo), _lex_bound(hi)
    return LexRange(lo_v, hi_v, lo_ex, hi_ex)


def _with_scores(s: Session, nodes: list[SkipNode]) -> list[Any]:
    if s.protocol >= 3:
        return [[n.member, n.score] for n in nodes]
    return [x for n in nodes for x in (n.member, n.score)]


def _walk(start: SkipNode | None, rev: bool, keep: Any) -> Iterator[SkipNode]:
    node = start
    while node is not None and keep(node):
        yield node
        node = node.backward if rev else node.forward[0]


def _select(
    zs: ZSet,
    by: str,
    lo: bytes,
    hi: bytes,
    *,
    rev: bool,
    offset: int = 0,
    limit: int = -1,
) -> list[SkipNode]:
    """Nodes of a range in reply order (descending when ``rev``).

    For ranks ``lo`` and ``hi`` are start and stop indexes in reply order;
    for scores and members they are always (min, max), whatever ``rev``.
    """
    sl = zs.sl
    if by == "rank":
        bounds = normalize_range(parse_int(lo), parse_int(hi), len(zs))
        if bounds is None:
            return []
        start, stop = bounds
        first = sl.by_rank(len(zs) - start if rev else start + 1)
        nodes = _walk(first, rev, lambda _n: True)
        return list(itertools.islice(nodes, stop - start + 1))
    if by == "score":
        r = parse_score_range(lo, hi)
        first = sl.last_in_score_range(r) if rev else sl.first_in_score_range(r)
        keep = (
            (lambda n: r.above_min(n.score))
            if rev
            else (lambda n: r.below_max(n.score))
        )
    else:
        lr = parse_lex_range(lo, hi)
        first = sl.last_in_lex_range(lr) if rev else sl.first_in_lex_range(lr)
        keep = (
            (lambda n: lr.above_min(n.member))
            if rev
            else (lambda n: lr.below_max(n.member))
        )
    if offset < 0:
        return []
    out: list[SkipNode] = []
    for node in _walk(first, rev, keep):
        if offset:
            offset -= 1
            continue
        if 0 <= limit <= len(out):
            break
        out.append(node)
    return out


# -- writes ------------------------------------------------------------------


@command("zadd", -4, "write denyoom fast", keys=(1, 1, 1))
def zadd(s: Session, argv: list[bytes]) -> Any:
    flags: set[bytes] = set()
    i = 2
    while i < len(argv) and argv[i].upper() in (
        b"NX",
        b"XX",
        b"GT",
        b"LT",
        b"CH",
        b"INCR",
    ):
        flags.add(argv[i].upper())
        i += 1
    pairs = argv[i:]
    if not pairs or len(pairs) % 2:
        raise ReplyError(SYNTAX)
    if {b"NX", b"XX"} <= flags:
        raise ReplyError("ERR XX and NX options at the same time are not compatible")
    if len(flags & {b"NX", b"GT", b"LT"}) > 1:
        raise ReplyError(
            "ERR GT, LT, and/or NX options at the same time are not compatible"
        )
    incr = b"INCR" in flags
    if incr and len(pairs) > 2:
        raise ReplyError("ERR INCR option supports a single increment-element pair")
    scored = [(parse_float(pairs[j]), pairs[j + 1]) for j in range(0, len(pairs), 2)]
    key = argv[1]
    zs = s.db.get_for_write(key, ZSet)
    created = zs is None
    work = ZSet() if zs is None else zs
    added = changed = 0
    result: float | None = None
    for score, member in scored:
        current = work.score(member)
        if current is None:
            if b"XX" in flags:
                continue
            new = score
        else:
            if b"NX" in flags:
                continue
            new = current + score if incr else score
            if math.isnan(new):
                raise ReplyError(_NAN_SCORE)
            if (b"GT" in flags and new <= current) or (
                b"LT" in flags and new >= current
            ):
                continue
        result = new
        if work.set(member, new):
            added += 1
        elif current != new:
            changed += 1
    if added or changed:
        if created:
            s.db.set(key, work)
        s.db.modified(key)
    if incr:
        return result
    return added + changed if b"CH" in flags else added


@command("zincrby", 4, "write denyoom fast", keys=(1, 1, 1))
def zincrby(s: Session, argv: list[bytes]) -> Any:
    delta = parse_float(argv[2])
    key, member = argv[1], argv[3]
    zs = s.db.get_for_write(key, ZSet)
    current = None if zs is None else zs.score(member)
    new = delta if current is None else current + delta
    if math.isnan(new):
        raise ReplyError(_NAN_SCORE)
    if zs is None:
        zs = ZSet()
        s.db.set(key, zs)
    zs.set(member, new)
    s.db.modified(key)
    return new


@command("zrem", -3, "write fast", keys=(1, 1, 1))
def zrem(s: Session, argv: list[bytes]) -> Any:
    zs = s.db.get_for_write(argv[1], ZSet)
    if zs is None:
        return 0
    removed = sum(zs.remove(m) for m in argv[2:])
    if removed:
        s.db.modified(argv[1])
        s.db.delete_if_empty(argv[1], zs)
    return removed


def _remove_range(s: Session, argv: list[bytes], by: str) -> int:
    # Parse before looking at the key: bad ranges are errors even if absent.
    delete: Callable[[ZSet], int]
    if by == "score":
        r = parse_score_range(argv[2], argv[3])
        delete = lambda zs: zs.sl.delete_range_by_score(r, zs.forget)  # noqa: E731
    elif by == "lex":
        lr = parse_lex_range(argv[2], argv[3])
        delete = lambda zs: zs.sl.delete_range_by_lex(lr, zs.forget)  # noqa: E731
    else:
        start, stop = parse_int(argv[2]), parse_int(argv[3])

        def delete(zs: ZSet) -> int:
            bounds = normalize_range(start, stop, len(zs))
            if bounds is None:
                return 0
            return zs.sl.delete_range_by_rank(bounds[0] + 1, bounds[1] + 1, zs.forget)

    key = argv[1]
    zs = s.db.get_for_write(key, ZSet)
    if zs is None:
        return 0
    removed = delete(zs)
    if removed:
        s.db.modified(key)
        s.db.delete_if_empty(key, zs)
    return removed


@command("zremrangebyscore", 4, "write", keys=(1, 1, 1))
def zremrangebyscore(s: Session, argv: list[bytes]) -> Any:
    return _remove_range(s, argv, "score")


@command("zremrangebyrank", 4, "write", keys=(1, 1, 1))
def zremrangebyrank(s: Session, argv: list[bytes]) -> Any:
    return _remove_range(s, argv, "rank")


@command("zremrangebylex", 4, "write", keys=(1, 1, 1))
def zremrangebylex(s: Session, argv: list[bytes]) -> Any:
    return _remove_range(s, argv, "lex")


def _pop(s: Session, argv: list[bytes], *, highest: bool) -> Any:
    if len(argv) > 3:
        raise ReplyError(SYNTAX)
    count = 1
    if len(argv) == 3:
        count = parse_int(argv[2])
        if count < 0:
            raise ReplyError(_OUT_OF_RANGE)
    key = argv[1]
    zs = s.db.get_for_write(key, ZSet)
    if zs is None or count == 0:
        return []
    nodes: list[SkipNode] = []
    node = zs.sl.tail if highest else zs.sl.header.forward[0]
    while node is not None and len(nodes) < count:
        nodes.append(node)
        node = node.backward if highest else node.forward[0]
    popped = [(n.member, n.score) for n in nodes]
    for member, _ in popped:
        zs.remove(member)
    s.db.modified(key)
    s.db.delete_if_empty(key, zs)
    s.engine.propagate_as([b"ZREM", key, *(m for m, _ in popped)])
    if len(argv) == 3 and s.protocol >= 3:
        return [[m, sc] for m, sc in popped]
    return [x for pair in popped for x in pair]


@command("zpopmin", -2, "write fast", keys=(1, 1, 1))
def zpopmin(s: Session, argv: list[bytes]) -> Any:
    return _pop(s, argv, highest=False)


@command("zpopmax", -2, "write fast", keys=(1, 1, 1))
def zpopmax(s: Session, argv: list[bytes]) -> Any:
    return _pop(s, argv, highest=True)


# -- reads -------------------------------------------------------------------


@command("zcard", 2, "readonly fast", keys=(1, 1, 1))
def zcard(s: Session, argv: list[bytes]) -> Any:
    zs = _zset(s, argv[1])
    return 0 if zs is None else len(zs)


@command("zscore", 3, "readonly fast", keys=(1, 1, 1))
def zscore(s: Session, argv: list[bytes]) -> Any:
    zs = _zset(s, argv[1])
    return None if zs is None else zs.score(argv[2])


@command("zmscore", -3, "readonly fast", keys=(1, 1, 1))
def zmscore(s: Session, argv: list[bytes]) -> Any:
    zs = _zset(s, argv[1])
    return [None if zs is None else zs.score(m) for m in argv[2:]]


def _rank(s: Session, argv: list[bytes], *, rev: bool) -> Any:
    withscore = False
    if len(argv) == 4:
        if argv[3].upper() != b"WITHSCORE":
            raise ReplyError(SYNTAX)
        withscore = True
    elif len(argv) > 4:
        raise ReplyError(SYNTAX)
    zs = _zset(s, argv[1])
    rank = None if zs is None else zs.rank(argv[2])
    if zs is None or rank is None:
        return None
    if rev:
        rank = len(zs) - 1 - rank
    return [rank, zs.score(argv[2])] if withscore else rank


@command("zrank", -3, "readonly fast", keys=(1, 1, 1))
def zrank(s: Session, argv: list[bytes]) -> Any:
    return _rank(s, argv, rev=False)


@command("zrevrank", -3, "readonly fast", keys=(1, 1, 1))
def zrevrank(s: Session, argv: list[bytes]) -> Any:
    return _rank(s, argv, rev=True)


def _count(s: Session, argv: list[bytes], by: str) -> int:
    sl_range: Any = (
        parse_score_range(argv[2], argv[3])
        if by == "score"
        else parse_lex_range(argv[2], argv[3])
    )
    zs = _zset(s, argv[1])
    if zs is None:
        return 0
    if by == "score":
        first = zs.sl.first_in_score_range(sl_range)
        last = zs.sl.last_in_score_range(sl_range)
    else:
        first = zs.sl.first_in_lex_range(sl_range)
        last = zs.sl.last_in_lex_range(sl_range)
    if first is None or last is None:
        return 0
    return (
        zs.sl.rank(last.score, last.member) - zs.sl.rank(first.score, first.member) + 1
    )


@command("zcount", 4, "readonly fast", keys=(1, 1, 1))
def zcount(s: Session, argv: list[bytes]) -> Any:
    return _count(s, argv, "score")


@command("zlexcount", 4, "readonly fast", keys=(1, 1, 1))
def zlexcount(s: Session, argv: list[bytes]) -> Any:
    return _count(s, argv, "lex")


def _range_reply(
    s: Session,
    argv: list[bytes],
    by: str,
    *,
    rev: bool,
    options: list[bytes],
    allow: frozenset[bytes],
) -> Any:
    withscores = False
    offset, limit = 0, -1
    has_limit = False
    i = 0
    while i < len(options):
        opt = options[i].upper()
        if opt == b"WITHSCORES" and opt in allow:
            withscores = True
            i += 1
        elif opt == b"LIMIT" and opt in allow and i + 2 < len(options):
            offset, limit = parse_int(options[i + 1]), parse_int(options[i + 2])
            has_limit = True
            i += 3
        else:
            raise ReplyError(SYNTAX)
    if has_limit and by == "rank":
        raise ReplyError(
            "ERR syntax error, LIMIT is only supported in combination with either "
            "BYSCORE or BYLEX"
        )
    if withscores and by == "lex":
        raise ReplyError(
            "ERR syntax error, WITHSCORES not supported in combination with BYLEX"
        )
    zs = _zset(s, argv[1])
    if zs is None:
        # Still validate the range arguments, as Redis does.
        _select(ZSet(), by, argv[2], argv[3], rev=rev)
        return []
    nodes = _select(zs, by, argv[2], argv[3], rev=rev, offset=offset, limit=limit)
    if withscores:
        return _with_scores(s, nodes)
    return [n.member for n in nodes]


_ALL = frozenset({b"WITHSCORES", b"LIMIT"})


@command("zrange", -4, "readonly", keys=(1, 1, 1))
def zrange(s: Session, argv: list[bytes]) -> Any:
    by, rev = "rank", False
    rest: list[bytes] = []
    for arg in argv[4:]:
        upper = arg.upper()
        if upper == b"BYSCORE":
            by = "score"
        elif upper == b"BYLEX":
            by = "lex"
        elif upper == b"REV":
            rev = True
        else:
            rest.append(arg)
    if rev and by != "rank":
        # ZRANGE ... REV takes (max, min); _select expects them swapped back.
        argv = [argv[0], argv[1], argv[3], argv[2]]
    return _range_reply(s, argv, by, rev=rev, options=rest, allow=_ALL)


@command("zrevrange", -4, "readonly", keys=(1, 1, 1))
def zrevrange(s: Session, argv: list[bytes]) -> Any:
    return _range_reply(
        s, argv, "rank", rev=True, options=argv[4:], allow=frozenset({b"WITHSCORES"})
    )


@command("zrangebyscore", -4, "readonly", keys=(1, 1, 1))
def zrangebyscore(s: Session, argv: list[bytes]) -> Any:
    return _range_reply(s, argv, "score", rev=False, options=argv[4:], allow=_ALL)


@command("zrevrangebyscore", -4, "readonly", keys=(1, 1, 1))
def zrevrangebyscore(s: Session, argv: list[bytes]) -> Any:
    swapped = [argv[0], argv[1], argv[3], argv[2]]
    return _range_reply(s, swapped, "score", rev=True, options=argv[4:], allow=_ALL)


@command("zrangebylex", -4, "readonly", keys=(1, 1, 1))
def zrangebylex(s: Session, argv: list[bytes]) -> Any:
    return _range_reply(
        s, argv, "lex", rev=False, options=argv[4:], allow=frozenset({b"LIMIT"})
    )


@command("zrevrangebylex", -4, "readonly", keys=(1, 1, 1))
def zrevrangebylex(s: Session, argv: list[bytes]) -> Any:
    swapped = [argv[0], argv[1], argv[3], argv[2]]
    return _range_reply(
        s, swapped, "lex", rev=True, options=argv[4:], allow=frozenset({b"LIMIT"})
    )


@command("zscan", -3, "readonly", keys=(1, 1, 1))
def zscan(s: Session, argv: list[bytes]) -> Any:
    cursor, count, match, _ = parse_scan_args(argv, 2, allow_type=False)
    zs = _zset(s, argv[1])
    if zs is None:
        return [b"0", []]
    cursor, batch = scan_command(zs.scores, cursor, count)
    out: list[bytes] = []
    for member, score in batch:
        if match is None or match(member):
            out += [member, format_double(score)]
    return [b"%d" % cursor, out]
