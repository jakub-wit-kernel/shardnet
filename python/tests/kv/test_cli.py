# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import argparse
import asyncio
import signal
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

from shardnet.common.errors import ConfigError
from shardnet.kv.cli import build_parser, load_config, quote, render
from shardnet.kv.client import KVClient
from shardnet.kv.resp import (
    NULL_ARRAY,
    BigNumber,
    ReplyError,
    RespSet,
    SimpleString,
    VerbatimString,
)
from shardnet.kv.server import KVServer

from .netutil import TIMEOUT, eventually, running_server


def tty(value: Any) -> str:
    return render(value, raw=False).decode()


def test_quote() -> None:
    assert quote(b'say "hi"\n') == '"say \\"hi\\"\\n"'
    assert quote("é".encode()) == '"\\xc3\\xa9"'
    assert quote(b"\\\t\x00") == '"\\\\\\t\\x00"'


@pytest.mark.parametrize(
    ("value", "text"),
    [
        (SimpleString(b"OK"), "OK"),
        (ReplyError("ERR nope"), "(error) ERR nope"),
        (None, "(nil)"),
        (NULL_ARRAY, "(nil)"),
        (42, "(integer) 42"),
        (1.5, "(double) 1.5"),
        (True, "(true)"),
        (BigNumber(10**30), f"(big number) {10**30}"),
        (b"v", '"v"'),
        ([], "(empty array)"),
        ({}, "(empty hash)"),
        (RespSet(), "(empty set)"),
        (VerbatimString("txt", b"# Server\r\nuptime:1\r\n"), "# Server\nuptime:1"),
        ([b"a", None, 3], '1) "a"\n2) (nil)\n3) (integer) 3'),
        (RespSet([b"x"]), '1~ "x"'),
    ],
)
def test_render_for_terminals(value: Any, text: str) -> None:
    assert tty(value) == text


def test_render_nested_and_aligned() -> None:
    nested = [[b"a", [b"b", b"c"]], b"d"]
    assert tty(nested) == ('1) 1) "a"\n   2) 1) "b"\n      2) "c"\n2) "d"')
    lines = tty([b"x"] * 10).split("\n")
    assert lines[0] == ' 1) "x"'
    assert lines[9] == '10) "x"'
    assert tty({b"k": [b"a", b"b"], b"n": 1}) == (
        '1# "k" => 1) "a"\n          2) "b"\n2# "n" => (integer) 1'
    )


def test_render_raw() -> None:
    assert render(b"bin\x00", raw=True) == b"bin\x00"
    assert render(7, raw=True) == b"7"
    assert render(None, raw=True) == b""
    assert render(ReplyError("ERR x"), raw=True) == b"ERR x"
    assert render([b"a", [b"b", 2]], raw=True) == b"a\nb\n2"
    assert render({b"k": b"v"}, raw=True) == b"k\nv"
    assert render(False, raw=True) == b"0"
    assert render(0.25, raw=True) == b"0.25"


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


@pytest.fixture
async def server() -> AsyncIterator[KVServer]:
    async with running_server() as server:
        yield server


async def test_cli_one_shot(server: KVServer) -> None:
    port = str(server.port)
    assert await run("cli", "-p", port, "SET", "k", "v") == (0, "OK\n", "")
    assert await run("cli", "-p", port, "GET", "k") == (0, "v\n", "")
    await run("cli", "-p", port, "RPUSH", "l", "a", "b c")
    code, out, _ = await run("cli", "-p", port, "--no-raw", "LRANGE", "l", "0", "-1")
    assert out == '1) "a"\n2) "b c"\n'
    code, out, _ = await run("cli", "-p", port, "--no-raw", "INCR", "k")
    assert code == 1
    assert out == "(error) ERR value is not an integer or out of range\n"
    code, out, _ = await run("cli", "-p", port, "--no-raw", "INFO", "keyspace")
    assert out == "# Keyspace\r\ndb0:keys=2,expires=0,avg_ttl=0\r\n\n"
    code, out, _ = await run("cli", "-p", port, "--no-raw", "CLIENT", "LIST")
    assert out.startswith("id=")
    code, out, _ = await run(
        "cli", "-p", port, "-n", "3", "--resp3", "--no-raw", "HELLO"
    )
    assert code == 0
    assert '1# "server" => "shardnet-kv"' in out


async def test_cli_reads_commands_from_stdin(server: KVServer) -> None:
    script = b'SET a "x y"\nGET a\n\nSELECT 2\nGET a\nBAD "quote\nINCR a\nquit\nGET a\n'
    code, out, err = await run("cli", "-p", str(server.port), stdin=script)
    assert (code, out.splitlines()) == (0, ["OK", "x y", "OK", "", "1"])
    assert "Invalid argument(s)" in err


async def test_cli_auth_and_connection_errors(server: KVServer) -> None:
    server.engine.config.requirepass = "pw"
    port = str(server.port)
    assert await run("cli", "-p", port, "-a", "pw", "PING") == (0, "PONG\n", "")
    code, _, err = await run("cli", "-p", port, "-a", "wrong", "PING")
    assert code == 1
    assert "WRONGPASS" in err
    code, _, err = await run("cli", "-p", "1", "PING")
    assert code == 1
    assert err.startswith("Could not connect to 127.0.0.1:1:")


async def test_cli_subscribe_streams_until_interrupted(server: KVServer) -> None:
    proc = await spawn("cli", "-p", str(server.port), "SUBSCRIBE", "news")
    assert proc.stdout is not None
    await eventually(lambda: server.engine.pubsub.numsub(b"news") == 1)
    async with await KVClient.connect(port=server.port) as c:
        await c.execute("PUBLISH", "news", "hello")
    lines = [await asyncio.wait_for(proc.stdout.readline(), TIMEOUT) for _ in range(6)]
    assert lines == [
        b"subscribe\n",
        b"news\n",
        b"1\n",
        b"message\n",
        b"news\n",
        b"hello\n",
    ]
    proc.send_signal(signal.SIGINT)
    assert await asyncio.wait_for(proc.wait(), TIMEOUT) == 0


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


async def test_shutdown_from_the_cli_stops_the_server(tmp_path: Path) -> None:
    proc = await spawn("serve", "--port", "0", "--dir", str(tmp_path))
    assert proc.stdout is not None
    line = (await asyncio.wait_for(proc.stdout.readline(), TIMEOUT)).decode()
    port = line.strip().split("=")[1]
    assert await run("cli", "-p", port, "SET", "k", "v") == (0, "OK\n", "")
    assert await run("cli", "-p", port, "SHUTDOWN", "SAVE") == (0, "", "")
    assert await asyncio.wait_for(proc.wait(), TIMEOUT) == 0
    assert (tmp_path / "dump.snkv").exists()
