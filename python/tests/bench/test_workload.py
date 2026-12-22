# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pickle
from typing import Any

import pytest

from shardnet.bench.workload import Workload, parse_resp_ops
from shardnet.common.config import build
from shardnet.common.errors import ConfigError


def test_defaults_match_snbench() -> None:
    w = Workload()
    assert (w.proto, w.conns, w.size, w.depth) == ("tcp", 32, 64, 1)
    assert (w.duration, w.warmup) == (5.0, 1.0)
    assert w.closed_loop


def test_build_from_toml_style_mapping() -> None:
    w = build(
        Workload,
        {
            "proto": "http",
            "conns": 4,
            "size": "4KiB",
            "duration": "250ms",
            "headers": ["X-A: 1", "Accept: */*"],
            "rate": 100,
        },
    )
    assert w.size == 4096
    assert w.duration == 0.25
    assert w.headers == ("X-A: 1", "Accept: */*")
    assert not w.closed_loop


@pytest.mark.parametrize(
    ("changes", "key"),
    [
        ({"proto": "sctp"}, "proto"),
        ({"host": ""}, "host"),
        ({"port": 0}, "port"),
        ({"conns": 0}, "conns"),
        ({"depth": 256}, "depth"),
        ({"size": 4}, "size"),
        ({"processes": 0}, "processes"),
        ({"processes": 4, "conns": 2}, "conns"),
        ({"duration": 0}, "duration"),
        ({"warmup": -1}, "warmup"),
        ({"rate": -5}, "rate"),
        ({"timeout": 0}, "timeout"),
        ({"keyspace": 0}, "keyspace"),
        ({"proto": "udp", "size": 70_000}, "size"),
        ({"method": "BREW"}, "method"),
        ({"path": "nope"}, "path"),
        ({"path": "/a b"}, "path"),
        ({"headers": ("NoColon",)}, "headers[0]"),
        ({"headers": ("Bad Name: x",)}, "headers[0]"),
        ({"headers": ("X: a\r\nInjected: 1",)}, "headers[0]"),
        ({"resp_ops": "flushall"}, "resp_ops"),
        ({"line": "two\nlines"}, "line"),
    ],
)
def test_validation(changes: dict[str, Any], key: str) -> None:
    with pytest.raises(ConfigError) as info:
        Workload(**changes)
    assert info.value.key == key


def test_lowercase_method_is_accepted() -> None:
    assert Workload(method="post").method == "post"


def test_udp_depth_is_one() -> None:
    assert Workload(proto="udp", depth=8).effective_depth == 1
    assert Workload(depth=8).effective_depth == 8


def test_split_spreads_connections_like_snbench() -> None:
    parts = Workload(conns=10, processes=3, rate=1000).split()
    assert [p.conns for p in parts] == [4, 3, 3]
    assert [p.processes for p in parts] == [1, 1, 1]
    assert sum(p.rate for p in parts) == pytest.approx(1000)
    assert len({p.seed for p in parts}) == 3


def test_workload_pickles_for_worker_processes() -> None:
    w = Workload(proto="resp", resp_ops="get=9,set=1", headers=("A: b",))
    assert pickle.loads(pickle.dumps(w)) == w  # noqa: S301 - our own bytes


def test_label() -> None:
    assert Workload(conns=64, depth=16).label() == "tcp conns=64 size=64 depth=16"
    assert Workload(rate=500).label().endswith("rate=500")


@pytest.mark.parametrize(
    ("spec", "mix"),
    [
        ("ping", {"ping": 1}),
        ("get=9,set=1", {"get": 9, "set": 1}),
        (" GET = 2 , get", {"get": 3}),
        ("set=0,get=1", {"set": 0, "get": 1}),
    ],
)
def test_parse_resp_ops(spec: str, mix: dict[str, int]) -> None:
    assert parse_resp_ops(spec) == mix


@pytest.mark.parametrize("spec", ["", "set=0", "get=x", "get=-1", "del=1"])
def test_parse_resp_ops_rejects(spec: str) -> None:
    with pytest.raises(ValueError, match=r"\S"):
        parse_resp_ops(spec)
