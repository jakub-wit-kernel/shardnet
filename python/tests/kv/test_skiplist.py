# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import random

import pytest

from shardnet.kv.skiplist import (
    LEX_NEG_INF,
    LEX_POS_INF,
    LexRange,
    ScoreRange,
    SkipList,
    SkipNode,
)

Ref = dict[bytes, float]


def ordered(ref: Ref) -> list[tuple[float, bytes]]:
    return sorted((score, member) for member, score in ref.items())


def contents(sl: SkipList) -> list[tuple[float, bytes]]:
    return [(n.score, n.member) for n in sl]


def check_invariants(sl: SkipList, ref: Ref) -> None:
    want = ordered(ref)
    assert contents(sl) == want
    assert len(sl) == len(want)
    # Backward links mirror forward links.
    back: list[tuple[float, bytes]] = []
    node = sl.tail
    while node is not None:
        back.append((node.score, node.member))
        node = node.backward
    assert back == want[::-1]
    # Spans at every level add up to the true distance between nodes.
    position = {id(n): i + 1 for i, n in enumerate(sl)}
    for level in range(sl.level):
        x: SkipNode | None = sl.header
        pos = 0
        while x is not None:
            nxt = x.forward[level]
            if nxt is None:
                break
            assert position[id(nxt)] - pos == x.span[level]
            pos = position[id(nxt)]
            x = nxt


def build(seed: int, n: int) -> tuple[SkipList, Ref]:
    rng = random.Random(seed)
    sl = SkipList(rng)
    ref: Ref = {}
    for i in range(n):
        member = b"m%04d" % i
        score = float(rng.randint(0, n // 4))
        sl.insert(score, member)
        ref[member] = score
    return sl, ref


def test_random_operations_against_sorted_reference() -> None:
    rng = random.Random(11)
    sl = SkipList(random.Random(12))
    ref: Ref = {}
    for step in range(3000):
        member = b"%d" % rng.randrange(400)
        score = float(rng.randint(-50, 50))
        if member in ref:
            if rng.random() < 0.5:
                assert sl.delete(ref.pop(member), member)
            else:
                node = sl.update_score(ref[member], member, score)
                assert (node.score, node.member) == (score, member)
                ref[member] = score
        else:
            sl.insert(score, member)
            ref[member] = score
        if step % 250 == 0:
            check_invariants(sl, ref)
    check_invariants(sl, ref)


def test_rank_and_by_rank() -> None:
    sl, ref = build(1, 500)
    for rank, (score, member) in enumerate(ordered(ref), start=1):
        assert sl.rank(score, member) == rank
        node = sl.by_rank(rank)
        assert node is not None
        assert (node.score, node.member) == (score, member)
    assert sl.rank(1.0, b"absent") == 0
    assert sl.by_rank(0) is None
    assert sl.by_rank(501) is None


def test_delete_of_missing_member() -> None:
    sl, _ = build(2, 10)
    assert not sl.delete(99.0, b"m0001")
    assert not sl.delete(0.0, b"nope")
    with pytest.raises(KeyError):
        sl.update_score(99.0, b"nope", 1.0)


def test_update_score_in_place_keeps_order() -> None:
    sl = SkipList()
    for i, m in enumerate([b"a", b"b", b"c"]):
        sl.insert(float(i * 10), m)
    sl.update_score(10.0, b"b", 15.0)
    sl.update_score(0.0, b"a", 25.0)
    assert contents(sl) == [(15.0, b"b"), (20.0, b"c"), (25.0, b"a")]


SCORE_RANGES = [
    ScoreRange(10, 40),
    ScoreRange(10, 40, minex=True, maxex=True),
    ScoreRange(float("-inf"), float("inf")),
    ScoreRange(-5, -1),
    ScoreRange(30, 10),
    ScoreRange(20, 20),
    ScoreRange(20, 20, minex=True),
    ScoreRange(200, 300),
]


@pytest.mark.parametrize("r", SCORE_RANGES, ids=repr)
def test_score_range_bounds(r: ScoreRange) -> None:
    sl, ref = build(3, 200)
    inside = [(s, m) for s, m in ordered(ref) if r.contains(s)]
    first, last = sl.first_in_score_range(r), sl.last_in_score_range(r)
    if not inside:
        assert first is None
        assert last is None
        return
    assert first is not None
    assert last is not None
    assert (first.score, first.member) == inside[0]
    assert (last.score, last.member) == inside[-1]
    walked = [(n.score, n.member) for n in sl.iter_from(first)][: len(inside)]
    assert walked == inside
    reverse = [(n.score, n.member) for n in sl.iter_from(last, reverse=True)]
    assert reverse[: len(inside)] == inside[::-1]


@pytest.mark.parametrize("r", SCORE_RANGES, ids=repr)
def test_delete_range_by_score(r: ScoreRange) -> None:
    sl, ref = build(4, 200)
    gone: list[bytes] = []
    removed = sl.delete_range_by_score(r, lambda n: gone.append(n.member))
    expected = sorted(m for m, s in ref.items() if r.contains(s))
    assert removed == len(expected)
    assert sorted(gone) == expected
    for m in expected:
        del ref[m]
    check_invariants(sl, ref)


@pytest.mark.parametrize(
    ("start", "end"), [(1, 1), (1, 100), (50, 60), (95, 200), (7, 3)]
)
def test_delete_range_by_rank(start: int, end: int) -> None:
    sl, ref = build(5, 100)
    want = ordered(ref)
    doomed = want[start - 1 : end]
    gone: list[bytes] = []
    assert sl.delete_range_by_rank(start, end, lambda n: gone.append(n.member)) == len(
        doomed
    )
    assert gone == [m for _, m in doomed]
    for _, m in doomed:
        del ref[m]
    check_invariants(sl, ref)


def lex_list() -> tuple[SkipList, list[bytes]]:
    members = sorted({b"a", b"b", b"bb", b"c", b"d", b"e", b"zz"})
    sl = SkipList(random.Random(1))
    for m in members:
        sl.insert(0.0, m)
    return sl, members


@pytest.mark.parametrize(
    "r",
    [
        LexRange(LEX_NEG_INF, LEX_POS_INF),
        LexRange(b"b", b"d"),
        LexRange(b"b", b"d", minex=True, maxex=True),
        LexRange(LEX_NEG_INF, b"c"),
        LexRange(b"c", LEX_POS_INF),
        LexRange(b"x", b"y"),
        LexRange(b"d", b"b"),
        LexRange(LEX_POS_INF, LEX_POS_INF),
        LexRange(LEX_NEG_INF, LEX_NEG_INF),
        LexRange(b"c", b"c", minex=True),
    ],
    ids=repr,
)
def test_lex_ranges(r: LexRange) -> None:
    sl, members = lex_list()
    inside = [m for m in members if r.contains(m)]
    first, last = sl.first_in_lex_range(r), sl.last_in_lex_range(r)
    assert (first.member if first else None) == (inside[0] if inside else None)
    assert (last.member if last else None) == (inside[-1] if inside else None)
    gone: list[bytes] = []
    assert sl.delete_range_by_lex(r, lambda n: gone.append(n.member)) == len(inside)
    assert gone == inside


def test_empty_list() -> None:
    sl = SkipList()
    assert list(sl) == []
    assert sl.tail is None
    assert sl.first_in_score_range(ScoreRange(0, 1)) is None
    assert sl.last_in_lex_range(LexRange(LEX_NEG_INF, LEX_POS_INF)) is None
    assert sl.delete_range_by_rank(1, 5, lambda n: None) == 0
