# SPDX-License-Identifier: Apache-2.0
"""The ``shardnet bench`` command as a user runs it: a separate process."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
from pathlib import Path

import pytest

from shardnet.common.netutil import free_port

BENCH = [sys.executable, "-m", "shardnet", "bench"]


def bench(*args: str, timeout: float = 30) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - our own command line
        [*BENCH, *args], capture_output=True, text=True, timeout=timeout, check=False
    )


def result_fields(output: str) -> dict[str, str]:
    line = next(x for x in output.splitlines() if x.startswith("RESULT "))
    return dict(kv.split("=", 1) for kv in line.split()[1:])


def test_help_lists_the_subcommands() -> None:
    proc = bench("--help")
    assert proc.returncode == 0
    for name in ("run", "matrix", "compare"):
        assert name in proc.stdout


def test_run_against_an_echo_server(echo_ports: tuple[int, int]) -> None:
    proc = bench(
        "run",
        "--port",
        str(echo_ports[0]),
        "--conns",
        "4",
        "--depth",
        "8",
        "--size",
        "128",
        "--duration",
        "0.3",
        "--warmup",
        "0.1",
    )
    assert proc.returncode == 0, proc.stderr
    fields = result_fields(proc.stdout)
    assert fields["proto"] == "tcp"
    assert (fields["conns"], fields["size"], fields["depth"]) == ("4", "128", "8")
    assert int(fields["reqs"]) > 0
    assert fields["errors"] == "0"


def test_run_two_processes_writes_json(
    echo_ports: tuple[int, int], tmp_path: Path
) -> None:
    out = tmp_path / "run.json"
    proc = bench(
        "run",
        "--port",
        str(echo_ports[0]),
        "--processes",
        "2",
        "--conns",
        "4",
        "--duration",
        "0.3",
        "--warmup",
        "0.05",
        "--format",
        "json",
        "--output",
        str(out),
    )
    assert proc.returncode == 0, proc.stderr
    doc = json.loads(out.read_text())
    assert doc["workload"]["processes"] == 2
    assert doc["stats"]["requests"] == int(result_fields(proc.stdout)["reqs"])


def test_refused_connection_exits_1() -> None:
    proc = bench(
        "run", "--port", str(free_port()), "--duration", "0.1", "--warmup", "0"
    )
    assert proc.returncode == 1
    assert "Connection refused" in proc.stderr


def test_usage_error_exits_2() -> None:
    proc = bench("run", "--depth", "1000")
    assert proc.returncode == 2
    assert "depth" in proc.stderr


@pytest.mark.parametrize("processes", ["1", "2"])
def test_sigint_stops_early_and_still_reports(
    echo_ports: tuple[int, int], processes: str
) -> None:
    args = ["run", "--port", str(echo_ports[0]), "--conns", "2", "--progress"]
    args += ["--processes", processes, "--warmup", "0", "--duration", "60"]
    proc = subprocess.Popen(  # noqa: S603 - our own command line
        [*BENCH, *args],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,  # its own process group, like a terminal job
    )
    try:
        assert proc.stderr is not None
        # The first progress line means a second of requests was measured.
        first = proc.stderr.readline()
        assert "req/s" in first, first
        os.killpg(proc.pid, signal.SIGINT)  # Ctrl-C hits the whole group
        out, err = proc.communicate(timeout=20)
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
    assert proc.returncode == 0, first + out + err
    assert "(interrupted)" in out
    assert int(result_fields(out)["reqs"]) > 0
