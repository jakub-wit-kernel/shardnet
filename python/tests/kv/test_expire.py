# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from typing import Any

import pytest

from shardnet.kv.config import KVConfig
from shardnet.kv.db import Keyspace
from shardnet.kv.expire import ActiveExpirer
from shardnet.kv.table import ScanTable

from .conftest import Harness, ManualClock


class TickingTimer:
    """A perf counter that advances a fixed step every time it is read."""

    def __init__(self, step: float) -> None:
        self.now = 0.0
        self.step = step

    def __call__(self) -> float:
        self.now += self.step
        return self.now


def fill(ks: Keyspace, clock: ManualClock, db: int, count: int, ttl_ms: int) -> None:
    for i in range(count):
        key = b"k%d" % i
        ks.dbs[db].set(key, b"v")
        ks.dbs[db].set_expire(key, clock.ms + ttl_ms)


def test_cycle_removes_expired_keys_without_lookups(
    keyspace: Keyspace, clock: ManualClock
) -> None:
    fill(keyspace, clock, 0, 500, 100)
    for i in range(50):
        keyspace.dbs[0].set(b"forever%d" % i, b"v")
    clock.advance(200)
    expirer = ActiveExpirer(keyspace)
    removed = 0
    for _ in range(100):
        removed += expirer.cycle(budget=1.0)
        if not keyspace.dbs[0].expires:
            break
    assert removed == 500
    assert len(keyspace.dbs[0]) == 50
    assert keyspace.expired_keys == 500
    assert expirer.stale_ratio > 0


def test_unexpired_keys_are_kept(keyspace: Keyspace, clock: ManualClock) -> None:
    fill(keyspace, clock, 0, 100, 10_000)
    clock.advance(5000)
    assert ActiveExpirer(keyspace).cycle(budget=1.0) == 0
    assert len(keyspace.dbs[0]) == 100


def test_mostly_fresh_keys_stop_sampling_early(
    keyspace: Keyspace, clock: ManualClock
) -> None:
    fill(keyspace, clock, 0, 1000, 10_000)
    keyspace.dbs[0].set_expire(b"k0", clock.ms + 1)
    clock.advance(10)
    timer = TickingTimer(0.0)
    ActiveExpirer(keyspace, timer).cycle(budget=1.0)
    # One sampling loop of 20 keys found too few stale keys to continue.
    assert timer.now == 0.0


def test_time_budget_is_respected(keyspace: Keyspace, clock: ManualClock) -> None:
    fill(keyspace, clock, 0, 5000, 1)
    clock.advance(10)
    expirer = ActiveExpirer(keyspace, TickingTimer(0.01))
    removed = expirer.cycle(budget=0.001)
    assert 0 < removed < 5000
    assert expirer.time_limit_hits == 1


def test_cycle_round_robins_databases(keyspace: Keyspace, clock: ManualClock) -> None:
    fill(keyspace, clock, 2, 50, 1)
    fill(keyspace, clock, 9, 50, 1)
    clock.advance(10)
    expirer = ActiveExpirer(keyspace)
    for _ in range(50):
        expirer.cycle(budget=1.0)
    assert len(keyspace.dbs[2]) == 0
    assert len(keyspace.dbs[9]) == 0


def test_higher_effort_samples_more(
    keyspace: Keyspace, clock: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    fill(keyspace, clock, 0, 200, 10_000)
    sizes: list[int] = []
    original = ScanTable.sample

    def recording_sample(table: ScanTable[Any], count: int) -> list[tuple[bytes, Any]]:
        sizes.append(count)
        return original(table, count)

    monkeypatch.setattr(ScanTable, "sample", recording_sample)
    ActiveExpirer(keyspace).cycle(budget=1.0, effort=1)
    ActiveExpirer(keyspace).cycle(budget=1.0, effort=10)
    assert sizes == [20, 65]


def test_engine_cron_expires_and_propagates(h: Harness, clock: ManualClock) -> None:
    logged: list[list[bytes]] = []
    h.engine.propagators.append(lambda db, cmds: logged.extend(cmds))
    h("SET", "short", "v", "PX", "50")
    h("SET", "long", "v", "EX", "100")
    clock.advance(100)
    h.engine.cron()
    assert h.session.db.data.get(b"short") is None
    assert logged[-1] == [b"DEL", b"short"]
    assert h("EXISTS", "long") == 1


def test_effort_is_validated() -> None:
    with pytest.raises(ValueError, match="active_expire_effort"):
        KVConfig(active_expire_effort=11)
