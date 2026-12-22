# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import tomllib
from pathlib import Path
from typing import Any

import pytest

from shardnet.bench.scenario import (
    load_scenario,
    parse_scenario,
    pick_port,
    select_runs,
    with_overrides,
)
from shardnet.common.errors import ConfigError

BASIC = """
name = "echo"
description = "TCP and UDP echo"

[target]
command = "build/snserver --tcp-port 0 --udp-port 0 --workers 2"

[target.env]
SHARDNET_LOG = "info"

[defaults]
duration = "2s"
warmup = "500ms"
conns = 64

[[runs]]
name = "single"
conns = 1

[[runs]]
name = "pipelined"
depth = 16

[[runs]]
name = "udp"
proto = "udp"
"""


def parse(text: str) -> Any:
    return parse_scenario(tomllib.loads(text))


def test_parses_target_defaults_and_runs() -> None:
    sc = parse(BASIC)
    assert sc.name == "echo"
    assert sc.description == "TCP and UDP echo"
    assert sc.target is not None
    assert sc.target.command[0] == "build/snserver"
    assert sc.target.command[-1] == "2"
    assert sc.target.env == {"SHARDNET_LOG": "info"}
    assert [r.name for r in sc.runs] == ["single", "pipelined", "udp"]
    single = sc.runs[0].workload({"tcp": 7001, "udp": 7002})
    assert (single.conns, single.duration, single.warmup) == (1, 2.0, 0.5)
    assert single.port == 7001
    assert sc.runs[1].workload({"tcp": 7001}).depth == 16
    assert sc.runs[2].workload({"tcp": 7001, "udp": 7002}).port == 7002


def test_command_may_be_a_list() -> None:
    sc = parse('[target]\ncommand = ["srv", "--port", "{port}"]\nports = "free"')
    assert sc.target is not None
    assert sc.target.command == ("srv", "--port", "{port}")
    assert sc.target.ports == "free"


def test_no_runs_means_one_run_of_the_defaults() -> None:
    sc = parse("[defaults]\nconns = 3\nport = 9000")
    assert len(sc.runs) == 1
    assert sc.runs[0].name == "run1"
    assert sc.runs[0].workload().port == 9000
    assert sc.target is None


def test_port_references() -> None:
    sc = parse('[target]\ncommand = "x"\n[[runs]]\nproto = "http"\nport = "{admin}"')
    run = sc.runs[0]
    assert run.port_ref() == "admin"
    assert run.workload({"admin": 8081, "tcp": 1}).port == 8081
    with pytest.raises(ConfigError, match="no port 'admin'"):
        run.workload({"tcp": 1})


@pytest.mark.parametrize(
    ("proto", "ports", "port"),
    [
        ("tcp", {"tcp": 1, "udp": 2}, 1),
        ("udp", {"tcp": 1, "udp": 2}, 2),
        ("http", {"tcp": 1, "http": 3}, 3),
        ("resp", {"tcp": 1}, 1),
        ("line", {"port": 5}, 5),
        ("udp", {"only": 9}, 9),
    ],
)
def test_pick_port(proto: str, ports: dict[str, int], port: int) -> None:
    assert pick_port(proto, ports) == port


def test_pick_port_ambiguous() -> None:
    with pytest.raises(ConfigError, match="cannot choose"):
        pick_port("http", {"a": 1, "b": 2})


@pytest.mark.parametrize(
    ("text", "key"),
    [
        ("bogus = 1", "bogus"),
        ("defaults = 3", "defaults"),
        ('[defaults]\nname = "x"', "defaults.name"),
        ("runs = 5", "runs"),
        ("runs = []", "runs"),
        ("[[runs]]\nconns = 0", "runs.run1.conns"),
        ("[[runs]]\nflavour = 1", "runs.run1.flavour"),
        ('[[runs]]\nname = "a"\n[[runs]]\nname = "a"', "runs.a"),
        ('[[runs]]\nport = "{tcp}"', "runs"),
        ("[target]\ncommand = []", "target.command"),
        ('[target]\ncommand = "x"\nready_pattern = "("', "target.ready_pattern"),
        ('[target]\ncommand = "x"\nports = "random"', "target.ports"),
        ("target = 1", "target"),
    ],
)
def test_validation(text: str, key: str) -> None:
    with pytest.raises(ConfigError) as info:
        parse(text)
    assert info.value.key == key


def test_load_scenario_names_it_after_the_file(tmp_path: Path) -> None:
    path = tmp_path / "nightly.toml"
    path.write_text("[defaults]\nconns = 2\n")
    sc = load_scenario(path)
    assert sc.name == "nightly"
    assert sc.base_dir == tmp_path


def test_load_scenario_reports_bad_toml(tmp_path: Path) -> None:
    path = tmp_path / "bad.toml"
    path.write_text("[defaults\n")
    with pytest.raises(ConfigError, match="invalid TOML"):
        load_scenario(path)


def test_matrix_is_a_cartesian_product() -> None:
    sc = parse(
        "[defaults]\nport = 7000\n"
        '[matrix]\nproto = "tcp"\nconns = [1, 64]\nsize = [64, 4096]\ndepth = [1, 16]\n'
    )
    assert len(sc.runs) == 8
    assert sc.runs[0].name == "conns=1 size=64 depth=1"
    assert sc.runs[-1].name == "conns=64 size=4096 depth=16"
    combos = {(w.conns, w.size, w.depth) for w in (r.workload() for r in sc.runs)}
    assert len(combos) == 8
    assert all(r.workload().proto == "tcp" for r in sc.runs)


def test_matrix_follows_explicit_runs() -> None:
    sc = parse(
        '[defaults]\nport = 1\n[[runs]]\nname = "first"\n[matrix]\ndepth = [2, 4]\n'
    )
    assert [r.name for r in sc.runs] == ["first", "depth=2", "depth=4"]


def test_matrix_of_scalars_is_one_run() -> None:
    sc = parse("[defaults]\nport = 1\n[matrix]\nconns = 3\ndepth = 2\n")
    assert [r.name for r in sc.runs] == ["conns=3"]


@pytest.mark.parametrize(
    ("text", "key"),
    [
        ("matrix = 1", "matrix"),
        ("[matrix]", "matrix"),
        ('[matrix]\nname = ["a"]', "matrix.name"),
        ("[matrix]\nconns = []", "matrix.conns"),
        ("[matrix]\nconns = [1, 0]", "runs.conns=0.conns"),
        (
            "[matrix]\na = ["
            + ",".join(["1"] * 101)
            + "]\nb = ["
            + ",".join(["1"] * 101)
            + "]",
            "matrix",
        ),
    ],
)
def test_matrix_validation(text: str, key: str) -> None:
    with pytest.raises(ConfigError) as info:
        parse(text)
    assert info.value.key == key


def test_overrides_apply_to_every_run() -> None:
    sc = with_overrides(parse(BASIC), {"duration": "1s", "warmup": "0"})
    assert all(r.workload({"tcp": 1, "udp": 2}).duration == 1.0 for r in sc.runs)
    assert sc.runs[0].workload({"tcp": 1}).conns == 1  # untouched settings stay


def test_overrides_are_validated() -> None:
    with pytest.raises(ConfigError, match="conns"):
        with_overrides(parse(BASIC), {"conns": "0"})
    with pytest.raises(ConfigError, match="names"):
        with_overrides(parse(BASIC), {"name": "x"})


def test_select_runs_by_name() -> None:
    sc = parse(BASIC)
    assert [r.name for r in select_runs(sc, "^(single|udp)$").runs] == ["single", "udp"]
    assert [r.name for r in select_runs(sc, "pipe").runs] == ["pipelined"]
    with pytest.raises(ConfigError, match="no run matches"):
        select_runs(sc, "nothing")
    with pytest.raises(ConfigError, match="regular expression"):
        select_runs(sc, "(")
