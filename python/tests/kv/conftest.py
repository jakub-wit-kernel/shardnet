# SPDX-License-Identifier: Apache-2.0
"""Fixtures for the kv tests: a manual clock and a seeded keyspace."""

from __future__ import annotations

import random

import pytest

from shardnet.kv.db import Keyspace


class ManualClock:
    """A wall clock that only moves when a test says so."""

    def __init__(self, start_ms: int = 1_700_000_000_000) -> None:
        self.ms = start_ms

    def now_ms(self) -> int:
        return self.ms

    def advance(self, ms: int) -> None:
        self.ms += ms


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock()


@pytest.fixture
def keyspace(clock: ManualClock) -> Keyspace:
    return Keyspace(clock=clock, rng=random.Random(1))
