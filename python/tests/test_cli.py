# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import subprocess
import sys
import types

import pytest

from shardnet import __version__, cli


def test_help_lists_every_command(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["--help"]) == 0
    out = capsys.readouterr().out
    for name in cli.COMMANDS:
        assert name in out


def test_no_arguments_prints_usage_and_fails(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert cli.main([]) == 2
    assert "usage" in capsys.readouterr().out


def test_version(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["--version"]) == 0
    assert capsys.readouterr().out.strip() == f"shardnet {__version__}"


def test_unknown_command(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["nope"]) == 2
    assert "unknown command 'nope'" in capsys.readouterr().err


def test_dispatches_to_package_main(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[list[str]] = []
    fake = types.ModuleType("fake_cmd")

    def fake_main(argv: list[str]) -> int:
        seen.append(list(argv))
        return 7

    fake.main = fake_main  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "fake_cmd", fake)
    monkeypatch.setitem(cli.COMMANDS, "fake", cli.Command("fake_cmd", "test"))
    assert cli.main(["fake", "--x", "1"]) == 7
    assert seen == [["--x", "1"]]


def test_missing_module_is_reported(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setitem(
        cli.COMMANDS, "ghost", cli.Command("shardnet._no_such_module", "x")
    )
    assert cli.main(["ghost"]) == 1
    assert "unavailable" in capsys.readouterr().err


def test_module_without_main(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "nomain_cmd", types.ModuleType("nomain_cmd"))
    monkeypatch.setitem(cli.COMMANDS, "nomain", cli.Command("nomain_cmd", "x"))
    assert cli.main(["nomain"]) == 1


def test_keyboard_interrupt_exits_130(monkeypatch: pytest.MonkeyPatch) -> None:
    mod = types.ModuleType("kbi_cmd")

    def kbi(argv: list[str]) -> int:
        raise KeyboardInterrupt

    mod.main = kbi  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "kbi_cmd", mod)
    monkeypatch.setitem(cli.COMMANDS, "kbi", cli.Command("kbi_cmd", "x"))
    assert cli.main(["kbi"]) == 130


def test_python_dash_m() -> None:
    out = subprocess.run(
        [sys.executable, "-m", "shardnet", "--version"],
        check=True,
        capture_output=True,
        text=True,
    )
    assert out.stdout.strip() == f"shardnet {__version__}"
