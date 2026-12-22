# SPDX-License-Identifier: Apache-2.0
"""Fixtures for the kv tests: a manual clock and a seeded keyspace."""

from __future__ import annotations

import random
from collections import deque
from typing import Any

import pytest

from shardnet.kv.config import KVConfig
from shardnet.kv.containers import HashValue, SetValue
from shardnet.kv.db import Keyspace
from shardnet.kv.engine import Engine
from shardnet.kv.resp import ReplyError
from shardnet.kv.session import Session


class ManualClock:
    """A wall clock that only moves when a test says so."""

    def __init__(self, start_ms: int = 1_700_000_000_000) -> None:
        self.ms = start_ms

    def now_ms(self) -> int:
        return self.ms

    def advance(self, ms: int) -> None:
        self.ms += ms


def keyspace_state(ks: Keyspace) -> dict[tuple[int, bytes], tuple[Any, int | None]]:
    """Every key as comparable plain data plus its expiry, for round trips."""
    out: dict[tuple[int, bytes], tuple[Any, int | None]] = {}
    for db in ks.dbs:
        for key, entry in db.data.items():
            value = entry.value
            plain: Any
            if isinstance(value, bytes):
                plain = value
            elif isinstance(value, deque):
                plain = ("list", list(value))
            elif isinstance(value, HashValue):
                plain = ("hash", dict(value.items()))
            elif isinstance(value, SetValue):
                plain = ("set", set(value.keys()))
            else:
                plain = ("zset", value.items())
            out[(db.index, key)] = (plain, db.expires.get(key))
    return out


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock()


@pytest.fixture
def keyspace(clock: ManualClock) -> Keyspace:
    return Keyspace(clock=clock, rng=random.Random(1))


class Harness:
    """An engine plus one session, driven without sockets."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine
        self.pushed: list[Any] = []
        self.session = self.new_session()

    def new_session(self) -> Session:
        return self.engine.open_session(deliver=self.pushed.append)

    def __call__(self, *args: Any, session: Session | None = None) -> Any:
        argv = [a if isinstance(a, bytes) else str(a).encode() for a in args]
        return self.engine.execute(session or self.session, argv)

    def ok(self, *args: Any) -> Any:
        """Run a command that must not fail and return its reply."""
        reply = self(*args)
        if isinstance(reply, ReplyError):
            raise AssertionError(f"{args!r} failed: {reply.message}")
        return reply

    def err(self, *args: Any) -> str:
        """Run a command that must fail and return the error message."""
        reply = self(*args)
        if not isinstance(reply, ReplyError):
            raise AssertionError(f"{args!r} succeeded with {reply!r}")
        return reply.message


@pytest.fixture
def config() -> KVConfig:
    return KVConfig()


@pytest.fixture
def engine(config: KVConfig, clock: ManualClock) -> Engine:
    return Engine(config, clock=clock, rng=random.Random(1))


@pytest.fixture
def h(engine: Engine) -> Harness:
    return Harness(engine)
