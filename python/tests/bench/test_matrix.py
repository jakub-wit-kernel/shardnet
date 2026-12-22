# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import dataclasses
import json
import sys
import tomllib
from pathlib import Path

import pytest

from shardnet.bench.matrix import pick_representative, run_matrix
from shardnet.bench.multiproc import WorkerError
from shardnet.bench.result import RunResult, load_runs
from shardnet.bench.scenario import Scenario, TargetSpec, parse_scenario
from shardnet.bench.stats import RecorderSnapshot
from shardnet.bench.target import Target
from shardnet.bench.workload import Workload
from shardnet.common.errors import ConfigError

from .conftest import ECHO_SERVER

PY = sys.executable


def scenario(body: str, command: list[str] | None = None) -> Scenario:
    cmd = command if command is not None else [PY, str(ECHO_SERVER)]
    head = f'name = "t"\n[target]\ncommand = {json.dumps(cmd)}\n'
    return parse_scenario(tomllib.loads(head + body))


def fake_runner(requests: int = 10) -> tuple[list[Workload], object]:
    seen: list[Workload] = []

    def runner(w: Workload) -> RecorderSnapshot:
        seen.append(w)
        return RecorderSnapshot(elapsed_s=1.0, requests=requests)

    return seen, runner


def test_real_matrix_against_a_subprocess_echo_server() -> None:
    sc = scenario(
        '[defaults]\nduration = "150ms"\nwarmup = 0\n'
        '[[runs]]\nname = "udp"\nproto = "udp"\nconns = 2\n'
        "[matrix]\nconns = [1, 2]\ndepth = 2\n"
    )
    progress: list[str] = []
    report = run_matrix(sc, on_result=lambda r: progress.append(r.name))
    assert report.ok, report.to_markdown()
    assert progress == ["udp", "conns=1", "conns=2"]
    assert set(report.ports) == {"tcp", "udp"}
    assert report.results[0].workload.port == report.ports["udp"]
    assert report.results[1].workload.port == report.ports["tcp"]
    assert all(r.stats.requests > 0 for r in report.results)
    assert report.target_exit == 0
    md = report.to_markdown()
    assert md.startswith("# Benchmark: t\n")
    assert "| run | proto | conns |" in md
    assert "Target stopped cleanly (exit 0)." in md
    doc = json.loads(report.to_json())
    assert doc["ok"] is True
    assert doc["target"]["ports"] == report.ports
    assert [r.name for r in load_runs(doc)] == ["udp", "conns=1", "conns=2"]


def test_free_port_target() -> None:
    # Keys right after the head still belong to the [target] table.
    sc = scenario(
        'ports = "free"\nready_pattern = ""\n'
        '[defaults]\nduration = "100ms"\nwarmup = 0\nconns = 1\n',
        [PY, str(ECHO_SERVER), "--port", "{port}"],
    )
    report = run_matrix(sc)
    assert report.ok, report.to_markdown()
    assert report.results[0].workload.port == report.ports["port"]


def test_target_that_fails_to_start() -> None:
    sc = scenario("[[runs]]\n[[runs]]\n", [PY, "-c", "raise SystemExit(4)"])
    seen, runner = fake_runner()
    report = run_matrix(sc, runner=runner)  # type: ignore[arg-type]
    assert not report.ok
    assert seen == []
    assert "status 4" in report.target_error
    assert set(report.failures) == {"run1", "run2"}
    assert "Target problem:" in report.to_markdown()


def test_unclean_target_exit_fails_the_report() -> None:
    sc = scenario("[[runs]]\n", [PY, str(ECHO_SERVER), "--exit-code", "2"])
    _, runner = fake_runner()
    report = run_matrix(sc, runner=runner)  # type: ignore[arg-type]
    assert len(report.results) == 1
    assert report.target_exit == 2
    assert "expected 0" in report.target_error
    assert not report.ok


def test_failed_rows_are_recorded_and_the_rest_continue() -> None:
    sc = scenario('[[runs]]\nname = "a"\n[[runs]]\nname = "b"\n[[runs]]\nname = "c"\n')
    calls: list[int] = []

    def runner(w: Workload) -> RecorderSnapshot:
        calls.append(1)
        if len(calls) == 2:
            raise WorkerError("worker 0 failed: boom")
        return RecorderSnapshot(elapsed_s=1.0, requests=5)

    report = run_matrix(sc, runner=runner)
    assert [r.name for r in report.results] == ["a", "c"]
    assert report.failures == {"b": "worker 0 failed: boom"}
    assert not report.ok
    assert "**b** did not run: worker 0 failed: boom" in report.to_markdown()


def test_target_dying_mid_matrix_skips_later_rows() -> None:
    sc = scenario('[[runs]]\nname = "a"\n[[runs]]\nname = "b"\n')
    made: list[Target] = []

    def factory(spec: TargetSpec, base: Path) -> Target:
        made.append(Target(spec, base_dir=base))
        return made[-1]

    def runner(w: Workload) -> RecorderSnapshot:
        made[0].kill()  # the server crashes during the first row
        return RecorderSnapshot(elapsed_s=1.0, requests=5)

    report = run_matrix(sc, runner=runner, target_factory=factory)
    assert [r.name for r in report.results] == ["a"]
    assert report.failures == {"b": "target is no longer running"}
    assert not report.ok


def test_rows_with_errors_fail_the_report() -> None:
    sc = scenario("[[runs]]\n")
    _, runner = fake_runner(requests=0)
    report = run_matrix(sc, runner=runner)  # type: ignore[arg-type]
    assert report.target_exit == 0
    assert not report.ok


def test_scenario_without_a_target() -> None:
    sc = parse_scenario(tomllib.loads("[defaults]\nport = 9\n"))
    seen, runner = fake_runner()
    report = run_matrix(sc, runner=runner)  # type: ignore[arg-type]
    assert report.ok
    assert seen[0].port == 9
    assert "target" not in report.to_markdown().split("\n", 3)[2]


def _attempt(rps: int, errors: int = 0) -> RunResult:
    snap = RecorderSnapshot(elapsed_s=1.0, requests=rps)
    snap.errors["timeout"] = errors
    return RunResult(Workload(), snap, name="r")


def test_pick_representative_takes_the_median_by_throughput() -> None:
    a, b, c = _attempt(100), _attempt(300), _attempt(200)
    assert pick_representative([a, b, c]) is c
    assert pick_representative([a, b]) is a  # lower middle: no lucky pick
    assert pick_representative([b]) is b


def test_pick_representative_never_hides_errors() -> None:
    bad = _attempt(250, errors=1)
    assert pick_representative([_attempt(100), bad, _attempt(200)]) is bad


def test_repeated_rows_report_the_median_and_the_spread() -> None:
    sc = dataclasses.replace(scenario('[[runs]]\nname = "a"\n'), repeat=3)
    rates = iter([300, 100, 200])

    def runner(w: Workload) -> RecorderSnapshot:
        return RecorderSnapshot(elapsed_s=1.0, requests=next(rates))

    report = run_matrix(sc, runner=runner)
    assert report.ok
    assert [r.stats.requests for r in report.results] == [200]
    assert report.attempts == {"a": [300.0, 100.0, 200.0]}
    assert "- a: 100 - 300 (66.7%)" in report.to_markdown()
    assert json.loads(report.to_json())["attempts"] == {"a": [300.0, 100.0, 200.0]}


def test_repeat_is_validated() -> None:
    for bad in ("0", "101", '"3"', "true"):
        with pytest.raises(ConfigError, match="repeat"):
            parse_scenario(tomllib.loads(f"repeat = {bad}\n[defaults]\nport = 1\n"))
    assert parse_scenario(tomllib.loads("repeat = 5\n")).repeat == 5
