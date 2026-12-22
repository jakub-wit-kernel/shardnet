# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from .conftest import Harness, ManualClock


@pytest.mark.parametrize(
    ("setup", "expected"),
    [
        (("SET", "k", "12345"), b"int"),
        (("SET", "k", "hello"), b"embstr"),
        (("SET", "k", "x" * 45), b"raw"),
        (("RPUSH", "k", "a"), b"quicklist"),
        (("HSET", "k", "f", "v"), b"hashtable"),
        (("SADD", "k", "m"), b"hashtable"),
        (("ZADD", "k", "1", "m"), b"skiplist"),
    ],
)
def test_object_encoding(h: Harness, setup: tuple[str, ...], expected: bytes) -> None:
    h.ok(*setup)
    assert h("OBJECT", "ENCODING", "k") == expected


def test_object_idletime_and_errors(h: Harness, clock: ManualClock) -> None:
    h.ok("SET", "k", "v")
    clock.advance(5_500)
    assert h("OBJECT", "IDLETIME", "k") == 5
    # OBJECT itself does not count as an access.
    assert h("OBJECT", "IDLETIME", "k") == 5
    h("GET", "k")
    assert h("OBJECT", "IDLETIME", "k") == 0
    assert h("OBJECT", "REFCOUNT", "k") == 1
    assert h("OBJECT", "ENCODING", "missing") is None
    assert h.err("OBJECT", "FREQ", "k").startswith("ERR An LFU maxmemory policy")
    assert h.err("OBJECT", "HELP", "k") == (
        "ERR unknown subcommand or wrong number of arguments for 'HELP'"
    )


def test_memory_usage(h: Harness) -> None:
    h.ok("SET", "small", "x")
    h.ok("SET", "big", "x" * 10_000)
    h.ok("RPUSH", "list", *["item"] * 1000)
    small = h("MEMORY", "USAGE", "small")
    assert 0 < small < h("MEMORY", "USAGE", "big")
    assert h("MEMORY", "USAGE", "big") >= 10_000
    assert h("MEMORY", "USAGE", "list", "SAMPLES", "0") > 1000 * 4
    assert h("MEMORY", "USAGE", "missing") is None
    assert h.err("MEMORY", "USAGE", "small", "SAMPLE", "5") == "ERR syntax error"
    assert h.err("MEMORY", "STATS").startswith("ERR unknown subcommand")
    total = sum(h("MEMORY", "USAGE", k) for k in ("small", "big", "list"))
    assert total == h.engine.keyspace.used_memory
