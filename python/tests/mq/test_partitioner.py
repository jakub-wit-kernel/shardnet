# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import collections
import os
import subprocess
import sys

import pytest

from shardnet.mq.partitioner import Partitioner, murmur2


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        # Kafka's Utils.murmur2 test vectors (signed 32-bit there).
        (b"21", -973932308),
        (b"foobar", -790332482),
        (b"a-little-bit-long-string", -985981536),
        (b"a-little-bit-longer-string", -1486304829),
        (b"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8", -58897971),
        (b"abc", 479470107),
    ],
)
def test_murmur2_reference_values(data: bytes, expected: int) -> None:
    assert murmur2(data) == expected & 0xFFFFFFFF


def test_same_key_same_partition() -> None:
    p = Partitioner()
    for key in (b"user-1", b"user-2", b"\x00\xff", b"x" * 37):
        first = p.partition("t", key, 12)
        assert all(p.partition("t", key, 12) == first for _ in range(5))
        assert 0 <= first < 12


def test_mapping_is_stable_across_processes() -> None:
    keys = [f"key-{i}".encode() for i in range(50)]
    here = [Partitioner().partition("t", k, 7) for k in keys]
    code = (
        "from shardnet.mq.partitioner import Partitioner;"
        "p=Partitioner();"
        f"print([p.partition('t', k, 7) for k in {keys!r}])"
    )
    out = subprocess.run(  # noqa: S603 - our interpreter, our code
        [sys.executable, "-c", code],
        check=True,
        capture_output=True,
        text=True,
        env={**os.environ, "PYTHONHASHSEED": "123"},
    ).stdout
    assert out.strip() == str(here)


def test_keys_spread_over_partitions() -> None:
    p = Partitioner()
    counts = collections.Counter(
        p.partition("t", str(i).encode(), 4) for i in range(4000)
    )
    assert set(counts) == {0, 1, 2, 3}
    assert min(counts.values()) > 800


def test_null_keys_round_robin_per_topic() -> None:
    p = Partitioner()
    assert [p.partition("a", None, 3) for _ in range(5)] == [0, 1, 2, 0, 1]
    assert p.partition("b", None, 3) == 0


def test_partition_count_must_be_positive() -> None:
    with pytest.raises(ValueError, match="at least one"):
        Partitioner().partition("t", b"k", 0)
