# SPDX-License-Identifier: Apache-2.0
"""Randomized model-based tests: the engine against plain Python references.

Each test applies thousands of random commands to the engine and to a
straightforward model built from dicts and lists, comparing every reply
and, periodically, the full contents.
"""

from __future__ import annotations

import random
from collections.abc import Callable
from typing import Any

import pytest

from shardnet.kv.resp import ReplyError

from .conftest import Harness

KEYS = [f"k{i}" for i in range(6)]
MEMBERS = [f"m{i}" for i in range(12)]


def b(x: str | int) -> bytes:
    return str(x).encode()


class Model:
    """Reference keyspace: key -> (type, value) with Python containers."""

    def __init__(self) -> None:
        self.data: dict[str, tuple[str, Any]] = {}

    def typed(self, key: str, kind: str) -> Any:
        entry = self.data.get(key)
        if entry is None:
            return None
        if entry[0] != kind:
            raise ReplyError("WRONGTYPE")
        return entry[1]

    def drop_if_empty(self, key: str) -> None:
        if key in self.data and not self.data[key][1]:
            del self.data[key]


def check(h: Harness, got: Any, want: Any, note: str) -> None:
    if isinstance(want, ReplyError):
        assert isinstance(got, ReplyError), note
        assert got.message.startswith(want.message), note
    else:
        assert got == want, note


def run_model(
    h: Harness,
    seed: int,
    steps: int,
    ops: list[Callable[[random.Random, Model], tuple[list[str], Any]]],
    dump: Callable[[Harness, Model], None],
) -> None:
    rng = random.Random(seed)
    model = Model()
    for step in range(steps):
        argv, want = rng.choice(ops)(rng, model)
        got = h(*argv)
        check(h, got, want, f"step {step}: {argv}")
        if step % 200 == 0:
            dump(h, model)
    dump(h, model)


def op(
    fn: Callable[[random.Random, Model, list[str]], Any],
    make: Callable[[random.Random], list[str]],
) -> Callable[[random.Random, Model], tuple[list[str], Any]]:
    """Build an op: ``make`` draws argv; ``fn`` applies it to the model."""

    def run(rng: random.Random, model: Model) -> tuple[list[str], Any]:
        argv = make(rng)
        try:
            return argv, fn(rng, model, argv)
        except ReplyError as e:
            return argv, e

    return run


def pick(rng: random.Random, pool: list[str], lo: int = 1, hi: int = 3) -> list[str]:
    return [rng.choice(pool) for _ in range(rng.randint(lo, hi))]


# -- lists --------------------------------------------------------------------


def _push(left: bool) -> Callable[[random.Random, Model, list[str]], Any]:
    def fn(rng: random.Random, m: Model, argv: list[str]) -> Any:
        items = m.typed(argv[1], "list")
        if items is None:
            items = []
            m.data[argv[1]] = ("list", items)
        for v in argv[2:]:
            if left:
                items.insert(0, b(v))
            else:
                items.append(b(v))
        return len(items)

    return fn


def _pop(left: bool) -> Callable[[random.Random, Model, list[str]], Any]:
    def fn(rng: random.Random, m: Model, argv: list[str]) -> Any:
        items = m.typed(argv[1], "list")
        if not items:
            return None
        value = items.pop(0 if left else -1)
        m.drop_if_empty(argv[1])
        return value

    return fn


def _lrange(rng: random.Random, m: Model, argv: list[str]) -> Any:
    items = m.typed(argv[1], "list") or []
    start, stop = int(argv[2]), int(argv[3])
    n = len(items)
    start = max(0, n + start) if start < 0 else start
    stop = n + stop if stop < 0 else stop
    return items[start : stop + 1] if start <= stop else []


def _lrem(rng: random.Random, m: Model, argv: list[str]) -> Any:
    items = m.typed(argv[1], "list")
    if items is None:
        return 0
    count, value = int(argv[2]), b(argv[3])
    limit = abs(count) or len(items)
    order = list(range(len(items)))
    if count < 0:
        order.reverse()
    doomed = [i for i in order if items[i] == value][:limit]
    for i in sorted(doomed, reverse=True):
        del items[i]
    m.drop_if_empty(argv[1])
    return len(doomed)


def _lset(rng: random.Random, m: Model, argv: list[str]) -> Any:
    items = m.typed(argv[1], "list")
    if items is None:
        raise ReplyError("ERR no such key")
    index = int(argv[2])
    if not -len(items) <= index < len(items):
        raise ReplyError("ERR index out of range")
    items[index] = b(argv[3])
    return b"OK"


LIST_OPS = [
    op(_push(True), lambda r: ["LPUSH", r.choice(KEYS), *pick(r, MEMBERS)]),
    op(_push(False), lambda r: ["RPUSH", r.choice(KEYS), *pick(r, MEMBERS)]),
    op(_pop(True), lambda r: ["LPOP", r.choice(KEYS)]),
    op(_pop(False), lambda r: ["RPOP", r.choice(KEYS)]),
    op(
        _lrange,
        lambda r: [
            "LRANGE",
            r.choice(KEYS),
            str(r.randint(-8, 8)),
            str(r.randint(-8, 8)),
        ],
    ),
    op(
        _lrem,
        lambda r: ["LREM", r.choice(KEYS), str(r.randint(-2, 2)), r.choice(MEMBERS)],
    ),
    op(
        _lset,
        lambda r: ["LSET", r.choice(KEYS), str(r.randint(-5, 5)), r.choice(MEMBERS)],
    ),
]


def dump_lists(h: Harness, m: Model) -> None:
    for key in KEYS:
        want = m.data[key][1] if key in m.data else []
        assert h("LRANGE", key, 0, -1) == want


def test_lists_against_python_lists(h: Harness) -> None:
    run_model(h, 1, 3000, LIST_OPS, dump_lists)


# -- hashes and sets ---------------------------------------------------------


def _hset(rng: random.Random, m: Model, argv: list[str]) -> Any:
    fields = m.typed(argv[1], "hash")
    if fields is None:
        fields = {}
        m.data[argv[1]] = ("hash", fields)
    added = 0
    for f, v in zip(argv[2::2], argv[3::2], strict=True):
        added += b(f) not in fields
        fields[b(f)] = b(v)
    return added


def _hdel(rng: random.Random, m: Model, argv: list[str]) -> Any:
    fields = m.typed(argv[1], "hash")
    if fields is None:
        return 0
    removed = sum(fields.pop(b(f), None) is not None for f in argv[2:])
    m.drop_if_empty(argv[1])
    return removed


def _hincrby(rng: random.Random, m: Model, argv: list[str]) -> Any:
    fields = m.typed(argv[1], "hash")
    if fields is None:
        fields = {}
        m.data[argv[1]] = ("hash", fields)
    current = fields.get(b(argv[2]), b"0")
    if not current.lstrip(b"-").isdigit():
        raise ReplyError("ERR hash value is not an integer")
    fields[b(argv[2])] = b(int(current) + int(argv[3]))
    return int(fields[b(argv[2])])


def _sadd(rng: random.Random, m: Model, argv: list[str]) -> Any:
    members = m.typed(argv[1], "set")
    if members is None:
        members = set()
        m.data[argv[1]] = ("set", members)
    before = len(members)
    members.update(b(x) for x in argv[2:])
    return len(members) - before


def _srem(rng: random.Random, m: Model, argv: list[str]) -> Any:
    members = m.typed(argv[1], "set")
    if members is None:
        return 0
    before = len(members)
    members.difference_update(b(x) for x in argv[2:])
    m.drop_if_empty(argv[1])
    return before - len(members)


def _sinterstore(rng: random.Random, m: Model, argv: list[str]) -> Any:
    sources = [m.typed(k, "set") for k in argv[2:]]
    result = set.intersection(*[s or set() for s in sources])
    if result:
        m.data[argv[1]] = ("set", set(result))
    else:
        m.data.pop(argv[1], None)
    return len(result)


def _del(rng: random.Random, m: Model, argv: list[str]) -> Any:
    return sum(m.data.pop(k, None) is not None for k in argv[1:])


def _hash_args(r: random.Random) -> list[str]:
    pairs = [
        x
        for _ in range(r.randint(1, 3))
        for x in (r.choice(MEMBERS), str(r.randint(0, 9)))
    ]
    return ["HSET", r.choice(KEYS), *pairs]


MIXED_OPS = [
    op(_hset, _hash_args),
    op(_hdel, lambda r: ["HDEL", r.choice(KEYS), *pick(r, MEMBERS)]),
    op(
        _hincrby,
        lambda r: ["HINCRBY", r.choice(KEYS), r.choice(MEMBERS), str(r.randint(-5, 5))],
    ),
    op(_sadd, lambda r: ["SADD", r.choice(KEYS), *pick(r, MEMBERS)]),
    op(_srem, lambda r: ["SREM", r.choice(KEYS), *pick(r, MEMBERS)]),
    op(_sinterstore, lambda r: ["SINTERSTORE", r.choice(KEYS), *pick(r, KEYS, 1, 2)]),
    op(_del, lambda r: ["DEL", *pick(r, KEYS, 1, 2)]),
]


def dump_mixed(h: Harness, m: Model) -> None:
    for key in KEYS:
        entry = m.data.get(key)
        kind = h("TYPE", key)
        if entry is None:
            assert kind == b"none"
        elif entry[0] == "hash":
            assert kind == b"hash"
            assert h("HGETALL", key) == entry[1]
        else:
            assert kind == b"set"
            assert set(h("SMEMBERS", key)) == entry[1]


def test_hashes_and_sets_against_dicts_and_sets(h: Harness) -> None:
    run_model(h, 2, 3000, MIXED_OPS, dump_mixed)


# -- sorted sets ----------------------------------------------------------------


def ranked(scores: dict[bytes, float]) -> list[bytes]:
    return [m for m, _ in sorted(scores.items(), key=lambda kv: (kv[1], kv[0]))]


def _zadd(rng: random.Random, m: Model, argv: list[str]) -> Any:
    scores = m.typed(argv[1], "zset")
    if scores is None:
        scores = {}
        m.data[argv[1]] = ("zset", scores)
    added = 0
    for sc, member in zip(argv[2::2], argv[3::2], strict=True):
        added += b(member) not in scores
        scores[b(member)] = float(sc)
    return added


def _zrem(rng: random.Random, m: Model, argv: list[str]) -> Any:
    scores = m.typed(argv[1], "zset")
    if scores is None:
        return 0
    removed = sum(scores.pop(b(x), None) is not None for x in argv[2:])
    m.drop_if_empty(argv[1])
    return removed


def _zrangebyscore(rng: random.Random, m: Model, argv: list[str]) -> Any:
    scores = m.typed(argv[1], "zset") or {}
    lo, hi = float(argv[2]), float(argv[3])
    return [x for x in ranked(scores) if lo <= scores[x] <= hi]


def _zrank(rng: random.Random, m: Model, argv: list[str]) -> Any:
    scores = m.typed(argv[1], "zset") or {}
    order = ranked(scores)
    return order.index(b(argv[2])) if b(argv[2]) in scores else None


def _zremrangebyrank(rng: random.Random, m: Model, argv: list[str]) -> Any:
    scores = m.typed(argv[1], "zset")
    if scores is None:
        return 0
    order = ranked(scores)
    n = len(order)
    start, stop = int(argv[2]), int(argv[3])
    start = max(0, n + start) if start < 0 else start
    stop = n + stop if stop < 0 else stop
    doomed = order[start : stop + 1] if start <= stop else []
    for x in doomed:
        del scores[x]
    m.drop_if_empty(argv[1])
    return len(doomed)


def _zadd_args(r: random.Random) -> list[str]:
    pairs = [
        x
        for _ in range(r.randint(1, 3))
        for x in (str(r.randint(-5, 5)), r.choice(MEMBERS))
    ]
    return ["ZADD", r.choice(KEYS), *pairs]


ZSET_OPS = [
    op(_zadd, _zadd_args),
    op(_zadd, _zadd_args),
    op(_zrem, lambda r: ["ZREM", r.choice(KEYS), *pick(r, MEMBERS)]),
    op(
        _zrangebyscore,
        lambda r: [
            "ZRANGEBYSCORE",
            r.choice(KEYS),
            str(r.randint(-6, 2)),
            str(r.randint(-2, 6)),
        ],
    ),
    op(_zrank, lambda r: ["ZRANK", r.choice(KEYS), r.choice(MEMBERS)]),
    op(
        _zremrangebyrank,
        lambda r: [
            "ZREMRANGEBYRANK",
            r.choice(KEYS),
            str(r.randint(-4, 4)),
            str(r.randint(-4, 4)),
        ],
    ),
]


def dump_zsets(h: Harness, m: Model) -> None:
    for key in KEYS:
        scores = m.data[key][1] if key in m.data else {}
        flat = h("ZRANGE", key, 0, -1, "WITHSCORES")
        expected = [x for member in ranked(scores) for x in (member, scores[member])]
        assert flat == expected


@pytest.mark.parametrize("seed", [3, 4])
def test_zsets_against_sorted_dicts(h: Harness, seed: int) -> None:
    run_model(h, seed, 3000, ZSET_OPS, dump_zsets)
