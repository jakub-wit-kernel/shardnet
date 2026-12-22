# SPDX-License-Identifier: Apache-2.0
"""The user guide's example scenario stays valid, and runs against snserver.

Set ``SHARDNET_SNSERVER`` to a built C ``snserver`` to run the example
end to end; otherwise only its parsing is checked.
"""

from __future__ import annotations

import dataclasses
import os
import re
import tomllib
from pathlib import Path

import pytest

from shardnet.bench.matrix import run_matrix
from shardnet.bench.scenario import Scenario, parse_scenario, with_overrides

GUIDE = Path(__file__).parents[2] / "docs" / "bench.md"


def example() -> Scenario:
    blocks = re.findall(r"```toml\n(.*?)```", GUIDE.read_text(), re.S)
    assert len(blocks) == 1
    return parse_scenario(tomllib.loads(blocks[0]))


def test_example_scenario_parses_as_documented() -> None:
    sc = example()
    assert sc.name == "snserver-echo"
    assert sc.repeat == 3
    assert sc.target is not None
    assert sc.target.command[0] == "build/snserver"
    assert sc.target.stop_pattern == "stopped"
    names = [r.name for r in sc.runs]
    assert names[:3] == ["single connection", "udp", "open loop 20k"]
    assert len(names) == 3 + 8
    assert names[-1] == "conns=1000 size=4096 depth=16"
    ports = {"tcp": 7000, "udp": 7001}
    assert sc.runs[1].workload(ports).port == 7001
    assert sc.runs[2].workload(ports).rate == 20000
    assert sc.runs[0].workload(ports).processes == 1
    assert all(r.workload(ports).processes == 2 for r in sc.runs[1:])


@pytest.mark.skipif(
    not os.environ.get("SHARDNET_SNSERVER"), reason="SHARDNET_SNSERVER not set"
)
def test_example_scenario_against_the_c_server() -> None:
    sc = example()
    assert sc.target is not None
    binary = os.environ["SHARDNET_SNSERVER"]
    target = dataclasses.replace(sc.target, command=(binary, *sc.target.command[1:]))
    quick = {"duration": "200ms", "warmup": "50ms", "conns": 8, "rate": 0}
    sc = with_overrides(dataclasses.replace(sc, target=target, repeat=1), quick)
    report = run_matrix(sc)
    assert report.ok, report.to_markdown()
    assert set(report.ports) >= {"tcp", "udp"}
    assert all(r.stats.requests > 0 for r in report.results)
