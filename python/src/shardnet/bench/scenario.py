# SPDX-License-Identifier: Apache-2.0
"""Scenario files: a target server and the runs to perform against it.

A scenario is a TOML file with an optional ``[target]`` table (the server
to start, see :mod:`shardnet.bench.target`), a ``[defaults]`` table of
:class:`~shardnet.bench.workload.Workload` settings, and the runs: a
``[[runs]]`` list, each entry overriding the defaults, and/or a
``[matrix]`` table whose list values are combined as a cartesian
product (``conns = [1, 64]`` and ``depth = [1, 16]`` make four runs).
Matrix runs are named after the settings that vary, such as
``conns=64 depth=16``, which keeps names stable for ``compare``.

A run's ``port`` may name one of the target's ports as ``"{tcp}"``.
Without one, the port is picked by protocol: the ``udp`` port for UDP
runs, a port named after the protocol if the target reports one, then
``tcp``, then ``port``. That fits ``snserver``'s
``listening tcp=... udp=...`` line with no configuration at all.

``repeat = N`` runs every row N times and reports the median run by
throughput, which makes comparisons between reports far less noisy;
the spread of all attempts is kept in the report.

Every run is validated when the file is loaded, before any server is
started, so a typo fails fast instead of after minutes of benchmarking.
"""

from __future__ import annotations

import dataclasses
import itertools
import re
import shlex
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from shardnet.common.config import build, duration_field, load_toml
from shardnet.common.errors import ConfigError

from .workload import Workload

__all__ = [
    "RunSpec",
    "Scenario",
    "TargetSpec",
    "load_scenario",
    "parse_scenario",
    "select_runs",
    "with_overrides",
]

_PORT_REF = re.compile(r"^\{(\w+)\}$")
_TOP_KEYS = {"name", "description", "target", "defaults", "runs", "matrix", "repeat"}
MAX_REPEAT = 100
MAX_RUNS = 10_000


@dataclass(frozen=True)
class TargetSpec:
    """The server under test and how to know it is up and down."""

    command: tuple[str, ...]
    ports: Literal["listening", "free"] = "listening"
    ready_pattern: str = r"^listening\b"
    ready_timeout: float = duration_field(10.0)
    stop_timeout: float = duration_field(10.0)
    stop_signal: Literal["SIGTERM", "SIGINT"] = "SIGTERM"
    stop_pattern: str = ""
    expect_exit: int = 0
    env: dict[str, str] = field(default_factory=dict)
    inherit_env: bool = True
    cwd: str = ""

    def __post_init__(self) -> None:
        if not self.command:
            raise ConfigError("target.command", "must not be empty")
        for key in ("ready_pattern", "stop_pattern"):
            try:
                re.compile(getattr(self, key))
            except re.error as e:
                raise ConfigError(
                    f"target.{key}", f"bad regular expression: {e}"
                ) from None


@dataclass(frozen=True)
class RunSpec:
    """One row of the scenario: a name and Workload settings."""

    name: str
    settings: Mapping[str, Any]

    def port_ref(self) -> str | None:
        """The target port name this run asks for, if any."""
        port = self.settings.get("port")
        if isinstance(port, str):
            m = _PORT_REF.match(port.strip())
            if m:
                return m.group(1)
        return None

    def workload(self, ports: Mapping[str, int] | None = None) -> Workload:
        """The validated workload, with its port resolved against ``ports``."""
        settings = dict(self.settings)
        if ports:
            ref = self.port_ref()
            if ref is not None:
                if ref not in ports:
                    raise ConfigError(
                        f"runs.{self.name}.port",
                        f"target has no port {ref!r} (it has: {', '.join(ports)})",
                    )
                settings["port"] = ports[ref]
            elif "port" not in settings:
                settings["port"] = pick_port(str(settings.get("proto", "tcp")), ports)
        elif self.port_ref() is not None:
            settings["port"] = 1  # validated now, resolved once the target is up
        where = f"runs.{self.name}"
        try:
            return build(Workload, settings, path=where)
        except ConfigError as e:
            if e.key.startswith(where):
                raise
            # Workload's own checks name the bare field; say which run.
            raise ConfigError(f"{where}.{e.key}", e.message) from None


def pick_port(proto: str, ports: Mapping[str, int]) -> int:
    """Default port for ``proto`` among the target's named ports."""
    for name in (proto, "udp" if proto == "udp" else "tcp", "port"):
        if name in ports:
            return ports[name]
    if len(ports) == 1:
        return next(iter(ports.values()))
    raise ConfigError("port", f"cannot choose a {proto} port from {', '.join(ports)}")


@dataclass(frozen=True)
class Scenario:
    name: str
    description: str
    target: TargetSpec | None
    runs: tuple[RunSpec, ...]
    base_dir: Path = Path()
    repeat: int = 1  # runs per row; the median by throughput is reported


def _target(data: Any) -> TargetSpec:
    if not isinstance(data, Mapping):
        raise ConfigError("target", "expected a table")
    data = dict(data)
    command = data.get("command")
    if isinstance(command, str):
        data["command"] = shlex.split(command)
    return build(TargetSpec, data, path="target")


def _matrix(data: Any) -> list[dict[str, Any]]:
    """Cartesian product of a ``[matrix]`` table, in key order."""
    if not isinstance(data, Mapping) or not data:
        raise ConfigError("matrix", "expected a non-empty table")
    if "name" in data:
        raise ConfigError("matrix.name", "matrix runs are named automatically")
    axes: list[tuple[str, list[Any]]] = []
    total = 1
    for key, value in data.items():
        values = list(value) if isinstance(value, list) else [value]
        if not values:
            raise ConfigError(f"matrix.{key}", "needs at least one value")
        axes.append((key, values))
        total *= len(values)
    if total > MAX_RUNS:
        raise ConfigError("matrix", f"expands to {total} runs (limit {MAX_RUNS})")
    varying = [key for key, values in axes if len(values) > 1] or [axes[0][0]]
    rows = [
        dict(combo)
        for combo in itertools.product(*([(k, v) for v in vs] for k, vs in axes))
    ]
    for row in rows:
        row["name"] = " ".join(f"{k}={row[k]}" for k in varying)
    return rows


def _runs(data: Mapping[str, Any], defaults: Mapping[str, Any]) -> list[RunSpec]:
    explicit = "runs" in data or "matrix" in data
    raw = data.get("runs", [] if explicit else [{}])
    if not isinstance(raw, list) or not all(isinstance(r, Mapping) for r in raw):
        raise ConfigError("runs", "expected a list of tables ([[runs]])")
    if "matrix" in data:
        raw = [*raw, *_matrix(data["matrix"])]
    runs = []
    for i, entry in enumerate(raw):
        settings = {**defaults, **entry}
        name = str(settings.pop("name", "") or f"run{i + 1}")
        runs.append(RunSpec(name, settings))
    return runs


def parse_scenario(data: Mapping[str, Any], base_dir: Path = Path()) -> Scenario:
    """Build and validate a :class:`Scenario` from parsed TOML."""
    unknown = sorted(set(data) - _TOP_KEYS)
    if unknown:
        raise ConfigError(
            unknown[0], f"unknown key (valid: {', '.join(sorted(_TOP_KEYS))})"
        )
    defaults = data.get("defaults", {})
    if not isinstance(defaults, Mapping):
        raise ConfigError("defaults", "expected a table")
    if "name" in defaults:
        raise ConfigError("defaults.name", "names belong to individual runs")
    target = _target(data["target"]) if "target" in data else None
    runs = _runs(data, defaults)
    if not runs:
        raise ConfigError("runs", "the scenario has no runs")
    if len(runs) > MAX_RUNS:
        raise ConfigError("runs", f"more than {MAX_RUNS} runs")
    seen: set[str] = set()
    for run in runs:
        if run.name in seen:
            raise ConfigError(f"runs.{run.name}", "duplicate run name")
        seen.add(run.name)
        run.workload()  # validate now
    if target is None and any(r.port_ref() for r in runs):
        raise ConfigError("runs", "port references like '{tcp}' need a [target]")
    repeat = data.get("repeat", 1)
    if isinstance(repeat, bool) or not isinstance(repeat, int):
        raise ConfigError("repeat", "expected an integer")
    if not 1 <= repeat <= MAX_REPEAT:
        raise ConfigError("repeat", f"must be between 1 and {MAX_REPEAT}")
    return Scenario(
        name=str(data.get("name", "")),
        description=str(data.get("description", "")),
        target=target,
        runs=tuple(runs),
        base_dir=base_dir,
        repeat=repeat,
    )


def load_scenario(path: str | Path) -> Scenario:
    """Load and validate a scenario file."""
    p = Path(path)
    scenario = parse_scenario(load_toml(p), base_dir=p.parent)
    if not scenario.name:
        scenario = dataclasses.replace(scenario, name=p.stem)
    return scenario


def with_overrides(scenario: Scenario, overrides: Mapping[str, Any]) -> Scenario:
    """``scenario`` with ``overrides`` applied to every run, revalidated.

    This is how a CI job shortens a scenario (``duration=1s``) without
    editing the file.
    """
    if "name" in overrides:
        raise ConfigError("name", "run names cannot be overridden")
    runs = tuple(RunSpec(r.name, {**r.settings, **overrides}) for r in scenario.runs)
    for run in runs:
        run.workload()
    return dataclasses.replace(scenario, runs=runs)


def select_runs(scenario: Scenario, pattern: str) -> Scenario:
    """Only the runs whose name matches the regular expression ``pattern``."""
    try:
        rx = re.compile(pattern)
    except re.error as e:
        raise ConfigError("--only", f"bad regular expression: {e}") from None
    runs = tuple(r for r in scenario.runs if rx.search(r.name))
    if not runs:
        names = ", ".join(r.name for r in scenario.runs[:10])
        raise ConfigError("--only", f"no run matches {pattern!r} (runs: {names})")
    return dataclasses.replace(scenario, runs=runs)
