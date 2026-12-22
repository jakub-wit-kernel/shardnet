# SPDX-License-Identifier: Apache-2.0
"""Run every row of a scenario against its target and report.

The runner starts the target (if the scenario has one), runs the rows in
order, and stops the target with a clean-exit check whatever happened in
between. A row that cannot run, or a target that dies mid-matrix, is
recorded in the report rather than aborting it silently: the report then
says exactly which rows are missing and why, and the command fails.

Rows run one at a time against a shared target, as in ``scripts/bench.sh``,
so their numbers are comparable; a crashed or wedged server is detected
after each row instead of poisoning every later one.
"""

from __future__ import annotations

import os
import platform
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from shardnet.common.errors import ConfigError
from shardnet.common.log import get_logger

from .multiproc import WorkerError, run_processes
from .render import render_json, render_markdown
from .result import RunResult
from .scenario import Scenario, TargetSpec
from .stats import RecorderSnapshot
from .target import Target, TargetError
from .workload import Workload

__all__ = ["MatrixReport", "host_description", "run_matrix"]

log = get_logger("bench")

Runner = Callable[[Workload], RecorderSnapshot]


def host_description() -> str:
    """``8 CPUs, Linux 6.8.0`` for report headers."""
    return f"{os.cpu_count() or '?'} CPUs, {platform.system()} {platform.release()}"


@dataclass
class MatrixReport:
    """Everything a matrix run produced, good or bad."""

    scenario: Scenario
    results: list[RunResult] = field(default_factory=list)
    failures: dict[str, str] = field(default_factory=dict)  # run name -> reason
    ports: dict[str, int] = field(default_factory=dict)
    target_command: str = ""
    target_exit: int | None = None
    target_error: str = ""
    host: str = field(default_factory=host_description)

    @property
    def ok(self) -> bool:
        """Every row ran without errors and the target shut down cleanly."""
        return (
            not self.failures
            and not self.target_error
            and len(self.results) == len(self.scenario.runs)
            and all(r.ok for r in self.results)
        )

    def _meta(self) -> dict[str, Any]:
        return {
            "scenario": self.scenario.name,
            "description": self.scenario.description,
            "host": self.host,
            "target": {
                "command": self.target_command,
                "ports": self.ports,
                "exit": self.target_exit,
                "error": self.target_error,
            },
            "failures": self.failures,
            "ok": self.ok,
        }

    def to_json(self) -> str:
        """A report document; ``compare`` and ``load_runs`` read it."""
        return render_json(self.results, self._meta())

    def to_markdown(self, *, series: bool = True) -> str:
        title = self.scenario.name or "benchmark"
        lines = [f"# Benchmark: {title}", ""]
        if self.scenario.description:
            lines += [self.scenario.description, ""]
        lines.append(f"- host: {self.host}")
        if self.target_command:
            lines.append(f"- target: `{self.target_command}`")
            ports = " ".join(f"{k}={v}" for k, v in self.ports.items())
            if ports:
                lines.append(f"- ports: {ports}")
        lines.append("")
        if self.results:
            lines += [render_markdown(self.results, series=series), ""]
        for name, reason in self.failures.items():
            lines.append(f"- **{name}** did not run: {reason}")
        if self.target_error:
            lines += ["", "Target problem:", "", "```", self.target_error, "```"]
        elif self.target_command:
            lines.append(f"Target stopped cleanly (exit {self.target_exit}).")
        return "\n".join(lines).rstrip() + "\n"


def run_matrix(
    scenario: Scenario,
    *,
    runner: Runner = run_processes,
    on_result: Callable[[RunResult], None] | None = None,
    target_factory: Callable[[TargetSpec, Path], Target] | None = None,
) -> MatrixReport:
    """Start the target, run every row, stop the target; never raises
    for a row or target failure, which go into the report instead."""
    report = MatrixReport(scenario)
    target: Target | None = None
    if scenario.target is not None:
        if target_factory is None:
            target = Target(scenario.target, base_dir=scenario.base_dir)
        else:
            target = target_factory(scenario.target, scenario.base_dir)
        try:
            report.ports = target.start()
        except TargetError as e:
            report.target_error = str(e)
            report.failures = {r.name: "target did not start" for r in scenario.runs}
            return report
        finally:
            report.target_command = " ".join(target.command)
    try:
        for spec in scenario.runs:
            if target is not None and not target.running:
                report.failures[spec.name] = "target is no longer running"
                continue
            try:
                workload = spec.workload(report.ports)
                log.info("running %s: %s", spec.name, workload.label())
                stats = runner(workload)
            except (ConfigError, WorkerError, OSError) as e:
                report.failures[spec.name] = str(e)
                continue
            result = RunResult(workload, stats, name=spec.name)
            report.results.append(result)
            if on_result is not None:
                on_result(result)
    finally:
        if target is not None:
            try:
                report.target_exit = target.stop()
            except TargetError as e:
                report.target_exit = target.exit_code
                report.target_error = str(e)
    return report
