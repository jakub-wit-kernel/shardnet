# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import json
import sys
import tomllib
from pathlib import Path

from shardnet.bench.matrix import run_matrix
from shardnet.bench.multiproc import WorkerError
from shardnet.bench.result import load_runs
from shardnet.bench.scenario import Scenario, TargetSpec, parse_scenario
from shardnet.bench.stats import RecorderSnapshot
from shardnet.bench.target import Target
from shardnet.bench.workload import Workload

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
