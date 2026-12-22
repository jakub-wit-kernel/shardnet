# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

import pytest

from shardnet.bench.cli import main
from shardnet.common.netutil import free_port

from .conftest import ECHO_SERVER
from .test_compare import run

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
    series = tmp_path / "series.csv"
    assert main([*args, "--series-csv", str(series), *SHORT]) == 0
    assert series.read_text().startswith("run,second,rps,")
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


def _save(path: Path, requests: int, latency_us: int) -> Path:
    path.write_text(json.dumps(run(requests, latency_us).to_dict()))
    return path


def test_compare_passes_within_thresholds(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    base = _save(tmp_path / "base.json", 1000, 100)
    new = _save(tmp_path / "new.json", 990, 104)
    args = ["compare", str(base), str(new), "--threshold", "p99=10%"]
    assert main([*args, "--threshold", "rps=-5%"]) == 0
    assert capsys.readouterr().out.rstrip().endswith("no regressions")


def test_compare_fails_on_a_regression(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    base = _save(tmp_path / "base.json", 1000, 100)
    new = _save(tmp_path / "new.json", 900, 100)
    assert main(["compare", str(base), str(new), "--threshold", "rps=-5%"]) == 1
    assert "REGRESSED" in capsys.readouterr().out


def test_compare_min_delta_suppresses_noise(tmp_path: Path) -> None:
    base = _save(tmp_path / "base.json", 1000, 100)
    new = _save(tmp_path / "new.json", 1000, 140)
    args = ["compare", str(base), str(new), "--threshold", "p99=10%"]
    assert main(args) == 1
    assert main([*args, "--min-delta", "p99=50us"]) == 0


def test_compare_writes_markdown(tmp_path: Path) -> None:
    base = _save(tmp_path / "base.json", 1000, 100)
    out = tmp_path / "diff.md"
    args = ["compare", str(base), str(base), "--format", "markdown"]
    assert main([*args, "--output", str(out)]) == 0
    assert out.read_text().startswith("| run | metric |")


@pytest.mark.parametrize(
    ("content", "message"),
    [
        (None, "No such file"),
        ("{", "not a bench result"),
        ('{"version": 7}', "version"),
    ],
)
def test_compare_bad_inputs(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    content: str | None,
    message: str,
) -> None:
    base = _save(tmp_path / "base.json", 1000, 100)
    bad = tmp_path / "bad.json"
    if content is not None:
        bad.write_text(content)
    assert main(["compare", str(base), str(bad)]) == 2
    assert message in capsys.readouterr().err


def test_compare_bad_threshold(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    base = _save(tmp_path / "base.json", 1000, 100)
    assert main(["compare", str(base), str(base), "--threshold", "p99=-5%"]) == 2
    assert "positive" in capsys.readouterr().err


def test_compare_without_common_runs(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    a, b = tmp_path / "a.json", tmp_path / "b.json"
    a.write_text(
        json.dumps({"runs": [run(name="x").to_dict(), run(name="y").to_dict()]})
    )
    b.write_text(
        json.dumps({"runs": [run(name="z").to_dict(), run(name="w").to_dict()]})
    )
    assert main(["compare", str(a), str(b)]) == 2
    assert "no runs in common" in capsys.readouterr().err


def _scenario_file(tmp_path: Path, body: str) -> Path:
    path = tmp_path / "scenario.toml"
    command = json.dumps([sys.executable, str(ECHO_SERVER)])
    path.write_text(f'name = "cli"\n[target]\ncommand = {command}\n{body}')
    return path


def test_matrix_writes_reports(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = _scenario_file(
        tmp_path, '[defaults]\nconns = 1\n[matrix]\nproto = ["tcp", "udp"]\n'
    )
    md, js = tmp_path / "out" / "report.md", tmp_path / "report.json"
    args = ["matrix", str(path), "--output", str(md), "--json", str(js)]
    assert main([*args, "--set", "duration=100ms", "--set", "warmup=0"]) == 0
    out = capsys.readouterr().out
    assert "== proto=tcp" in out
    assert out.count("RESULT ") == 2
    assert "| proto=udp | udp |" in md.read_text()
    assert len(json.loads(js.read_text())["runs"]) == 2


def test_matrix_dry_run_lists_rows(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = _scenario_file(tmp_path, '[[runs]]\nname = "x"\nport = "{tcp}"\n[[runs]]\n')
    assert main(["matrix", str(path), "--dry-run"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[0].startswith("x: tcp conns=32")
    assert "port={tcp}" in lines[0]
    assert "port=auto" in lines[1]
    assert main(["matrix", str(path), "--dry-run", "--only", "^x$"]) == 0
    assert capsys.readouterr().out.count("\n") == 1


def test_matrix_quiet_prints_nothing_and_fails_on_unclean_exit(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "s.toml"
    command = json.dumps([sys.executable, str(ECHO_SERVER), "--exit-code", "5"])
    path.write_text(f"[target]\ncommand = {command}\n[defaults]\nconns = 1\n")
    args = ["matrix", str(path), "--quiet", "--set", "duration=50ms"]
    assert main([*args, "--set", "warmup=0"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "status 5, expected 0" in captured.err


@pytest.mark.parametrize(
    ("body", "extra", "message"),
    [
        ("[[runs]]\nconns = 0\n", [], "runs.run1.conns"),
        ("", ["--set", "nope"], "KEY=VALUE"),
        ("", ["--set", "depth=999"], "depth"),
        ("", ["--repeat", "0"], "--repeat"),
        ("", ["--only", "nomatch"], "no run matches"),
    ],
)
def test_matrix_config_errors(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    body: str,
    extra: list[str],
    message: str,
) -> None:
    path = _scenario_file(tmp_path, body)
    assert main(["matrix", str(path), "--dry-run", *extra]) == 2
    assert message in capsys.readouterr().err


def test_matrix_missing_file(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    assert main(["matrix", str(tmp_path / "none.toml")]) == 2
    assert "not found" in capsys.readouterr().err


def test_compare_fails_when_a_baseline_run_is_missing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    base, new = tmp_path / "base.json", tmp_path / "new.json"
    base.write_text(
        json.dumps({"runs": [run(name="a").to_dict(), run(name="b").to_dict()]})
    )
    new.write_text(json.dumps({"runs": [run(name="a").to_dict()]}))
    assert main(["compare", str(base), str(new)]) == 1
    assert "missing from" in capsys.readouterr().err
    assert main(["compare", str(base), str(new), "--allow-missing"]) == 0
