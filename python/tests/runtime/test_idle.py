# SPDX-License-Identifier: Apache-2.0
"""``IdleList`` ordering and expiry, independent of any loop."""

from __future__ import annotations

from shardnet.runtime.idle import IdleList


def test_empty_list() -> None:
    idle: IdleList[str] = IdleList()
    assert len(idle) == 0
    assert idle.oldest() is None
    assert idle.next_expiry(5.0) is None
    assert idle.expired(100.0, 1.0) == []


def test_touch_orders_by_activity() -> None:
    idle: IdleList[str] = IdleList()
    idle.touch("a", 1.0)
    idle.touch("b", 2.0)
    idle.touch("c", 3.0)
    assert list(idle) == ["a", "b", "c"]
    idle.touch("a", 4.0)
    assert list(idle) == ["b", "c", "a"]
    assert idle.oldest() == ("b", 2.0)
    assert idle.last_active("a") == 4.0


def test_next_expiry_follows_the_oldest_entry() -> None:
    idle: IdleList[int] = IdleList()
    idle.touch(1, 10.0)
    idle.touch(2, 12.0)
    assert idle.next_expiry(5.0) == 15.0
    idle.touch(1, 13.0)
    assert idle.next_expiry(5.0) == 17.0


def test_expired_stops_at_first_live_entry() -> None:
    idle: IdleList[str] = IdleList()
    for i, key in enumerate("abcde"):
        idle.touch(key, float(i))
    assert idle.expired(now=6.0, timeout=4.0) == ["a", "b", "c"]
    assert list(idle) == list("abcde")
    for key in "abc":
        idle.remove(key)
    assert idle.expired(now=6.0, timeout=4.0) == []


def test_expiry_is_inclusive_like_the_c_sweep() -> None:
    idle: IdleList[str] = IdleList()
    idle.touch("a", 1.0)
    assert idle.expired(now=2.0, timeout=1.0) == ["a"]


def test_remove_and_contains() -> None:
    idle: IdleList[str] = IdleList()
    idle.touch("a", 1.0)
    idle.touch("b", 2.0)
    assert "a" in idle
    assert idle.remove("a")
    assert not idle.remove("a")
    assert "a" not in idle
    assert list(idle) == ["b"]


def test_touch_is_constant_time_for_many_entries() -> None:
    idle: IdleList[int] = IdleList()
    n = 50_000
    for i in range(n):
        idle.touch(i, float(i))
    for i in range(0, n, 2):
        idle.touch(i, float(n + i))
    expired = idle.expired(now=float(n), timeout=1.0)
    assert expired == list(range(1, n, 2))
