# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import random

import pytest

from shardnet.kv.config import KVConfig
from shardnet.kv.engine import Engine

from .conftest import Harness, ManualClock

OOM = "OOM command not allowed when used memory > 'maxmemory'."


def harness(clock: ManualClock, policy: str, samples: int = 64) -> Harness:
    cfg = KVConfig(maxmemory_policy=policy, maxmemory_samples=samples)  # type: ignore[arg-type]
    return Harness(Engine(cfg, clock=clock, rng=random.Random(5)))


def fill(h: Harness, count: int, size: int = 1000) -> int:
    for i in range(count):
        h("SET", f"key{i:03d}", "x" * size)
    return h.engine.keyspace.used_memory


def test_noeviction_refuses_writes_but_allows_reads(clock: ManualClock) -> None:
    h = harness(clock, "noeviction")
    used = fill(h, 10)
    h.engine.config.maxmemory = used // 2
    assert h.err("SET", "more", "x") == OOM
    assert h.err("LPUSH", "l", "x") == OOM
    assert h("GET", "key001") == b"x" * 1000
    assert h("DEL", "key001") == 1
    assert h.engine.keyspace.evicted_keys == 0


def test_allkeys_lru_evicts_idle_keys(clock: ManualClock) -> None:
    h = harness(clock, "allkeys-lru")
    used = fill(h, 20)
    clock.advance(10_000)
    for i in range(10, 20):
        h("GET", f"key{i:03d}")
    h.engine.config.maxmemory = used * 6 // 10
    assert h("SET", "trigger", "x") == b"OK"
    survivors = {k.decode() for k in h("KEYS", "key*")}
    # Every recently used key survived; only idle ones were evicted.
    assert {f"key{i:03d}" for i in range(10, 20)} <= survivors
    assert h.engine.keyspace.evicted_keys == 20 - len(survivors) >= 8
    assert h.engine.keyspace.used_memory <= h.engine.config.maxmemory


def test_volatile_lru_only_touches_keys_with_ttl(clock: ManualClock) -> None:
    h = harness(clock, "volatile-lru")
    used = fill(h, 10)
    for i in range(5):
        h("EXPIRE", f"key{i:03d}", "1000")
    h.engine.config.maxmemory = used * 7 // 10
    h("SET", "trigger", "x")
    remaining = {k.decode() for k in h("KEYS", "key*")}
    assert {f"key{i:03d}" for i in range(5, 10)} <= remaining
    assert len(remaining) < 10


def test_volatile_policy_without_candidates_is_oom(clock: ManualClock) -> None:
    h = harness(clock, "volatile-random")
    used = fill(h, 5)
    h.engine.config.maxmemory = used // 2
    assert h.err("SET", "x", "y") == OOM


def test_volatile_ttl_evicts_soonest_expiring(clock: ManualClock) -> None:
    h = harness(clock, "volatile-ttl")
    used = fill(h, 6)
    for i in range(6):
        h("EXPIRE", f"key{i:03d}", str(100 * (i + 1)))
    h.engine.config.maxmemory = used * 6 // 10
    h("SET", "trigger", "x")
    remaining = sorted(k.decode() for k in h("KEYS", "key*"))
    assert remaining == [f"key{i:03d}" for i in range(6 - len(remaining), 6)]


@pytest.mark.parametrize("policy", ["allkeys-random", "volatile-random"])
def test_random_policies_get_under_the_limit(clock: ManualClock, policy: str) -> None:
    h = harness(clock, policy)
    used = fill(h, 50)
    for i in range(50):
        h("EXPIRE", f"key{i:03d}", "1000")
    h.engine.config.maxmemory = used // 3
    assert h("SET", "trigger", "x") == b"OK"
    assert h.engine.keyspace.used_memory <= used // 3


def test_eviction_propagates_deletes(clock: ManualClock) -> None:
    h = harness(clock, "allkeys-lru")
    logged: list[list[bytes]] = []
    h.engine.propagators.append(lambda db, cmds: logged.extend(cmds))
    used = fill(h, 4)
    h.engine.config.maxmemory = used - 10
    h("SET", "trigger", "x")
    assert logged[-2][0] == b"DEL"
    assert logged[-1] == [b"SET", b"trigger", b"x"]


def test_approximate_lru_with_few_samples(clock: ManualClock) -> None:
    h = harness(clock, "allkeys-lru", samples=5)
    used = fill(h, 200, size=200)
    clock.advance(60_000)
    hot = [f"key{i:03d}" for i in range(150, 200)]
    for key in hot:
        h("GET", key)
    h.engine.config.maxmemory = used // 2
    h("SET", "trigger", "x")
    survivors = {k.decode() for k in h("KEYS", "key*")}
    # Sampling is approximate, but recently used keys should mostly survive.
    assert len(survivors & set(hot)) >= 40


def test_samples_are_validated() -> None:
    with pytest.raises(ValueError, match="maxmemory_samples"):
        KVConfig(maxmemory_samples=0)
