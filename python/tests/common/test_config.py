# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import enum
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

import pytest

from shardnet.common.config import (
    build,
    duration_field,
    env_overrides,
    load_toml,
    merge,
    size_field,
    to_dict,
)
from shardnet.common.errors import ConfigError


class Policy(enum.Enum):
    LRU = "lru"
    RANDOM = "random"


@dataclass(frozen=True)
class Limits:
    max_clients: int = 100
    max_value: int = size_field(512 * 1024 * 1024)
    idle: float = duration_field(0.0)


@dataclass(frozen=True)
class Settings:
    listen: str = "127.0.0.1:6379"
    workers: int = 1
    verbose: bool = False
    ratio: float = 0.5
    policy: Policy = Policy.LRU
    mode: Literal["fast", "safe"] = "safe"
    data_dir: Path | None = None
    peers: list[str] = field(default_factory=list)
    weights: dict[str, int] = field(default_factory=dict)
    limits: Limits = field(default_factory=Limits)

    def __post_init__(self) -> None:
        if self.workers < 1:
            raise ValueError("workers must be >= 1")


def test_defaults() -> None:
    s = build(Settings)
    assert s == Settings()
    assert build(Settings, None) == Settings()


def test_converts_every_supported_type() -> None:
    s = build(
        Settings,
        {
            "listen": ":7000",
            "workers": "0x4",
            "verbose": "yes",
            "ratio": 2,
            "policy": "RANDOM",
            "mode": "fast",
            "data_dir": "/var/lib/x",
            "peers": "a:1, b:2",
            "weights": {"a": "3"},
            "limits": {"max_clients": 7, "max_value": "1MiB", "idle": "1m"},
        },
    )
    assert s.workers == 4
    assert s.verbose is True
    assert s.ratio == 2.0
    assert s.policy is Policy.RANDOM
    assert s.mode == "fast"
    assert s.data_dir == Path("/var/lib/x")
    assert s.peers == ["a:1", "b:2"]
    assert s.weights == {"a": 3}
    assert s.limits == Limits(7, 1024 * 1024, 60.0)


def test_optional_accepts_null_strings() -> None:
    assert build(Settings, {"data_dir": "none"}).data_dir is None
    assert build(Settings, {"data_dir": None}).data_dir is None


@pytest.mark.parametrize(
    ("data", "key"),
    [
        ({"workers": "many"}, "workers"),
        ({"workers": True}, "workers"),
        ({"verbose": "maybe"}, "verbose"),
        ({"ratio": "x"}, "ratio"),
        ({"ratio": False}, "ratio"),
        ({"policy": "fifo"}, "policy"),
        ({"mode": "turbo"}, "mode"),
        ({"listen": 5}, "listen"),
        ({"peers": 5}, "peers"),
        ({"weights": [1]}, "weights"),
        ({"limits": 3}, "limits"),
        ({"limits": {"max_value": "lots"}}, "limits.max_value"),
        ({"limits": {"idle": "soon"}}, "limits.idle"),
        ({"limits": {"nope": 1}}, "limits.nope"),
        ({"typo": 1}, "typo"),
        ({"data_dir": 5}, "data_dir"),
    ],
)
def test_errors_name_the_key(data: dict[str, object], key: str) -> None:
    with pytest.raises(ConfigError) as info:
        build(Settings, data)
    assert info.value.key == key


def test_post_init_errors_become_config_errors() -> None:
    with pytest.raises(ConfigError, match="workers must be >= 1"):
        build(Settings, {"workers": 0})


def test_rejects_non_dataclass_and_non_mapping() -> None:
    with pytest.raises(TypeError):
        build(int, {})
    with pytest.raises(ConfigError, match="expected a table"):
        build(Settings, [1, 2])  # type: ignore[arg-type]


def test_tuple_fields() -> None:
    @dataclass
    class T:
        pair: tuple[int, str] = (0, "")
        many: tuple[int, ...] = ()

    t = build(T, {"pair": [1, "x"], "many": "1,2,3"})
    assert t.pair == (1, "x")
    assert t.many == (1, 2, 3)
    with pytest.raises(ConfigError, match="expected 2 items"):
        build(T, {"pair": [1]})


def test_unsupported_type_is_reported() -> None:
    @dataclass
    class Odd:
        value: complex = 0j

    with pytest.raises(ConfigError, match="unsupported"):
        build(Odd, {"value": 1})


def test_load_toml(tmp_path: Path) -> None:
    p = tmp_path / "c.toml"
    p.write_text('workers = 3\n[limits]\nmax_value = "2KiB"\n')
    s = build(Settings, load_toml(p))
    assert s.workers == 3
    assert s.limits.max_value == 2048


def test_load_toml_errors(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="not found"):
        load_toml(tmp_path / "missing.toml")
    bad = tmp_path / "bad.toml"
    bad.write_text("workers = = 3\n")
    with pytest.raises(ConfigError, match="invalid TOML"):
        load_toml(bad)


def test_env_overrides_nest_on_double_underscore() -> None:
    env = {
        "SHARDNET_KV_WORKERS": "2",
        "SHARDNET_KV_LIMITS__MAX_CLIENTS": "9",
        "SHARDNET_KV_": "ignored",
        "SHARDNET_KV_BAD__": "ignored",
        "OTHER": "x",
    }
    data = env_overrides("SHARDNET_KV", env)
    assert data == {"workers": "2", "limits": {"max_clients": "9"}}
    s = build(Settings, data)
    assert s.workers == 2
    assert s.limits.max_clients == 9


def test_env_overrides_ignores_scalar_table_clash() -> None:
    env = {"P_A": "1", "P_A__B": "2"}
    assert env_overrides("P", env)["a"] in ("1", {"b": "2"})


def test_merge_is_deep_and_non_destructive() -> None:
    base = {"a": 1, "t": {"x": 1, "y": 2}}
    out = merge(base, {"t": {"y": 3}, "b": 2})
    assert out == {"a": 1, "b": 2, "t": {"x": 1, "y": 3}}
    assert base == {"a": 1, "t": {"x": 1, "y": 2}}


def test_to_dict_round_trips() -> None:
    s = build(Settings, {"policy": "random", "peers": ["x"], "data_dir": "/d"})
    plain = to_dict(s)
    assert plain["policy"] == "random"
    assert plain["limits"]["max_clients"] == 100
    plain["data_dir"] = str(plain["data_dir"])
    assert build(Settings, plain) == s
