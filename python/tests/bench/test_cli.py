# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from shardnet.bench.cli import main
from shardnet.common.netutil import free_port

SHORT = ["--duration", "0.15", "--warmup", "0.02", "--conns", "2"]


def test_help(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["--help"]) == 0
    assert "run" in capsys.readouterr().out


def test_missing_command_is_a_usage_error(capsys: pytest.CaptureFixture[str]) -> None:
    assert main([]) == 2
    assert "required" in capsys.readouterr().err


def test_run_prints_snbench_text(
    echo_ports: tuple[int, int], capsys: pytest.CaptureFixture[str]
) -> None:
    rc = main(["run", "--port", str(echo_ports[0]), "--depth", "4", *SHORT])
    out = capsys.readouterr().out
    assert rc == 0
    assert out.startswith("tcp 127.0.0.1:")
    assert out.splitlines()[-1].startswith("RESULT proto=tcp conns=2 size=64 depth=4 ")


def test_run_udp_with_human_units(
    echo_ports: tuple[int, int], capsys: pytest.CaptureFixture[str]
) -> None:
    args = ["run", "--proto", "udp", "--port", str(echo_ports[1]), "--size", "1KiB"]
    args += ["--duration", "150ms", "--warmup", "0", "--conns", "2"]
    assert main(args) == 0
    assert " size=1024 " in capsys.readouterr().out


@pytest.mark.parametrize("fmt", ["json", "csv", "markdown"])
def test_run_formats_to_stdout(
    echo_ports: tuple[int, int], capsys: pytest.CaptureFixture[str], fmt: str
) -> None:
    assert main(["run", "--port", str(echo_ports[0]), "--format", fmt, *SHORT]) == 0
    out = capsys.readouterr().out
    if fmt == "json":
        assert json.loads(out)["metrics"]["reqs"] > 0
    elif fmt == "csv":
        assert next(csv.DictReader(out.splitlines()))["proto"] == "tcp"
    else:
        assert out.startswith("| proto | conns |")


def test_run_writes_the_output_file_and_still_prints_text(
    echo_ports: tuple[int, int], capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    target = tmp_path / "sub" / "run.json"
    args = ["run", "--port", str(echo_ports[0]), "--format", "json"]
    assert main([*args, "--output", str(target), "--name", "x", *SHORT]) == 0
    assert json.loads(target.read_text())["name"] == "x"
    assert "RESULT proto=tcp" in capsys.readouterr().out


def test_refused_connection_fails_with_the_reason(
    capsys: pytest.CaptureFixture[str],
) -> None:
    port = free_port()
    rc = main(["run", "--port", str(port), "--warmup", "0", "--duration", "0.1"])
    captured = capsys.readouterr()
    assert rc == 1
    assert "reqs=0" in captured.out
    assert "Connection refused" in captured.err


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--conns", "0"], "conns"),
        (["--size", "big"], "invalid size"),
        (["--duration", "soon"], "invalid duration"),
        (["--proto", "sctp"], "invalid choice"),
        (["--header", "nocolon"], "headers[0]"),
    ],
)
def test_bad_options(
    capsys: pytest.CaptureFixture[str], args: list[str], message: str
) -> None:
    assert main(["run", *args]) == 2
    assert message in capsys.readouterr().err
