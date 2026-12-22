# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import socket
import sys
from pathlib import Path
from typing import Any

import pytest

from shardnet.bench.scenario import TargetSpec
from shardnet.bench.target import Target, TargetError, placeholders

from .conftest import ECHO_SERVER

PY = sys.executable


def spec(*command: str, **changes: Any) -> TargetSpec:
    return TargetSpec(command=command, **changes)


def echo_round_trip(port: int) -> bytes:
    with socket.create_connection(("127.0.0.1", port), timeout=5) as s:
        s.sendall(b"ping")
        return s.recv(16)


def test_placeholders() -> None:
    assert placeholders(("srv", "--port={port}", "{udp_port}", "{port}")) == [
        "port",
        "udp_port",
    ]
    assert placeholders(("a", "{{literal}}")) == []
    with pytest.raises(TargetError, match="bad placeholder"):
        placeholders(("{0}",))
    with pytest.raises(TargetError, match="bad placeholder"):
        placeholders(("{oops",))


def test_ports_from_the_listening_line() -> None:
    target = Target(spec(PY, str(ECHO_SERVER)))
    ports = target.start()
    try:
        assert set(ports) == {"tcp", "udp"}
        assert target.running
        assert echo_round_trip(ports["tcp"]) == b"ping"
    finally:
        assert target.stop() == 0
    assert not target.running
    assert "stopped" in target.read_log()


def test_free_ports_are_substituted_into_the_command() -> None:
    target = Target(
        spec(PY, str(ECHO_SERVER), "--port", "{port}", ports="free", ready_pattern="")
    )
    with target:
        assert list(target.ports) == ["port"]
        assert target.command[-1] == str(target.ports["port"])
        assert echo_round_trip(target.ports["port"]) == b"ping"
    assert target.exit_code == 0


def test_environment_and_working_directory(tmp_path: Path) -> None:
    script = (
        "import os; print('listening tcp=1', os.environ['BENCH_X'], os.getcwd(), "
        "flush=True); import time; time.sleep(30)"
    )
    target = Target(
        spec(PY, "-c", script, env={"BENCH_X": "hello"}, cwd="sub"),
        base_dir=tmp_path,
    )
    (tmp_path / "sub").mkdir()
    target.start()
    try:
        line = target.read_log()
        assert "hello" in line
        assert str(tmp_path / "sub") in line
    finally:
        target.kill()


def test_exit_before_ready_shows_the_output() -> None:
    target = Target(spec(PY, "-c", "print('bad flag'); raise SystemExit(3)"))
    with pytest.raises(TargetError, match="status 3 before it was ready") as info:
        target.start()
    assert "bad flag" in str(info.value)
    assert not target.running


def test_ready_timeout_kills_the_target() -> None:
    target = Target(spec(PY, "-c", "import time; time.sleep(30)", ready_timeout=0.3))
    with pytest.raises(TargetError, match=r"not ready within 0\.3s"):
        target.start()
    assert not target.running


def test_ready_line_without_ports() -> None:
    target = Target(
        spec(
            PY, "-c", "print('listening soon', flush=True); import time; time.sleep(30)"
        )
    )
    with pytest.raises(TargetError, match="no name=port pairs"):
        target.start()
    assert not target.running


def test_missing_executable() -> None:
    with pytest.raises(TargetError, match="cannot start"):
        Target(spec("/nonexistent/snserver")).start()


def test_unclean_exit_status_is_an_error() -> None:
    target = Target(spec(PY, str(ECHO_SERVER), "--exit-code", "3"))
    target.start()
    with pytest.raises(TargetError, match="status 3, expected 0"):
        target.stop()


def test_expected_exit_status_can_be_configured() -> None:
    target = Target(spec(PY, str(ECHO_SERVER), "--exit-code", "3", expect_exit=3))
    target.start()
    assert target.stop() == 3


def test_stop_timeout_kills_a_server_that_ignores_sigterm() -> None:
    script = (
        "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        "print('listening tcp=1', flush=True); time.sleep(30)"
    )
    target = Target(spec(PY, "-c", script, stop_timeout=0.3))
    target.start()
    with pytest.raises(TargetError, match=r"did not stop within 0\.3s"):
        target.stop()
    assert not target.running


def test_stop_pattern_must_appear() -> None:
    target = Target(spec(PY, str(ECHO_SERVER), stop_pattern="^drained"))
    target.start()
    with pytest.raises(TargetError, match="lacks"):
        target.stop()
    ok = Target(spec(PY, str(ECHO_SERVER), stop_pattern="^stopped$"))
    ok.start()
    assert ok.stop() == 0


def test_sigint_can_be_the_stop_signal() -> None:
    target = Target(spec(PY, str(ECHO_SERVER), stop_signal="SIGINT"))
    target.start()
    assert target.stop() == 0


def test_target_that_died_is_reported_on_stop() -> None:
    script = "print('listening tcp=1', flush=True)"
    target = Target(spec(PY, "-c", script))
    target.start()
    assert target._proc is not None
    target._proc.wait(timeout=10)
    with pytest.raises(TargetError, match="exited early"):
        target.stop()


def test_stop_before_start() -> None:
    with pytest.raises(TargetError, match="not started"):
        Target(spec(PY)).stop()


def test_context_manager_kills_on_error() -> None:
    target = Target(spec(PY, str(ECHO_SERVER)))
    with pytest.raises(RuntimeError, match="boom"), target:
        raise RuntimeError("boom")
    assert not target.running
