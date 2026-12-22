# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import argparse
import asyncio
import signal
import sys
from pathlib import Path

import pytest

from shardnet.common.errors import ConfigError
from shardnet.kv.cli import build_parser, load_config
from shardnet.kv.client import KVClient

from .netutil import TIMEOUT


def parse_serve(*argv: str) -> argparse.Namespace:
    return build_parser().parse_args(["serve", *argv])


def test_config_precedence(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    toml = tmp_path / "kv.toml"
    toml.write_text(
        'port = 7000\nhz = 20\nmaxmemory = "1MiB"\nmaxmemory_policy = "allkeys-lru"\n'
    )
    monkeypatch.setenv("SHARDNET_KV_HZ", "30")
    monkeypatch.setenv("SHARDNET_KV_PORT", "7001")
    cfg = load_config(
        parse_serve("--config", str(toml), "--port", "7002", "--appendonly")
    )
    assert cfg.port == 7002
    assert cfg.hz == 30
    assert cfg.maxmemory == 1024 * 1024
    assert cfg.maxmemory_policy == "allkeys-lru"
    assert cfg.appendonly is True
    assert load_config(parse_serve()).appendonly is False
    monkeypatch.setenv("SHARDNET_KV_HZ", "0")
    with pytest.raises(ConfigError, match="hz must be between 1 and 500"):
        load_config(parse_serve())
    monkeypatch.delenv("SHARDNET_KV_HZ")
    bad = tmp_path / "bad.toml"
    bad.write_text("no_such_setting = 1\n")
    with pytest.raises(ConfigError, match="unknown setting"):
        load_config(parse_serve("--config", str(bad)))


async def spawn(*argv: str, stdin: bytes | None = None) -> asyncio.subprocess.Process:
    return await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "shardnet",
        "kv",
        *argv,
        stdin=asyncio.subprocess.PIPE
        if stdin is not None
        else asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )


async def run(*argv: str, stdin: bytes | None = None) -> tuple[int, str, str]:
    proc = await spawn(*argv, stdin=stdin)
    out, err = await asyncio.wait_for(proc.communicate(stdin), TIMEOUT)
    assert proc.returncode is not None
    return proc.returncode, out.decode(), err.decode()


async def test_serve_runs_until_sigterm_and_persists(tmp_path: Path) -> None:
    argv = ("serve", "--port", "0", "--dir", str(tmp_path), "--appendonly")
    proc = await spawn(*argv)
    assert proc.stdout is not None
    line = (await asyncio.wait_for(proc.stdout.readline(), TIMEOUT)).decode()
    assert line.startswith("listening kv=")
    port = int(line.strip().split("=")[1])
    async with await KVClient.connect(port=port) as c:
        assert await c.execute("SET", "durable", "yes") == b"OK"
    proc.send_signal(signal.SIGTERM)
    assert await asyncio.wait_for(proc.wait(), TIMEOUT) == 0
    assert b"durable" in (tmp_path / "appendonly.aof").read_bytes()

    proc = await spawn(*argv)
    assert proc.stdout is not None
    line = (await asyncio.wait_for(proc.stdout.readline(), TIMEOUT)).decode()
    port = int(line.strip().split("=")[1])
    async with await KVClient.connect(port=port) as c:
        assert await c.execute("GET", "durable") == b"yes"
    proc.send_signal(signal.SIGTERM)
    assert await asyncio.wait_for(proc.wait(), TIMEOUT) == 0


async def test_serve_rejects_bad_settings(tmp_path: Path) -> None:
    code, out, err = await run("serve", "--port", "0", "--maxmemory", "lots")
    assert code == 2
    assert out == ""
    assert "maxmemory" in err
