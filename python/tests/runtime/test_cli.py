# SPDX-License-Identifier: Apache-2.0
"""``shardnet echo`` end to end, as a real subprocess."""

from __future__ import annotations

import asyncio
import contextlib
import re
import signal
import socket
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import pytest

from shardnet.runtime import cli
from shardnet.runtime.echo import EchoConfig
from shardnet.runtime.server import Server
from shardnet.runtime.supervisor import RestartPolicy, Supervisor

from .netutil import HOST, connect, echo_once, read_until_eof, udp_client
from .procutil import ServerProcess

LISTENING = re.compile(r"listening tcp=(-?\d+) udp=(-?\d+) workers=(\d+)")


@asynccontextmanager
async def echo_server(
    *args: str, env: dict[str, str] | None = None
) -> AsyncIterator[tuple[ServerProcess, int, int]]:
    """Start ``shardnet echo`` and parse its listening line."""
    proc = await ServerProcess.start(
        ["-m", "shardnet", "echo", "--host", HOST, *args], env=env
    )
    try:
        line = await proc.next_line()
        match = LISTENING.fullmatch(line)
        assert match, line
        yield proc, int(match[1]), int(match[2])
    finally:
        await proc.close()


async def test_forked_workers_echo_and_drain_on_sigterm() -> None:
    args = ("--tcp-port", "0", "--udp-port", "0", "--workers", "2", "--drain", "2s")
    async with echo_server(*args) as (proc, tcp, udp):
        assert tcp > 0
        assert udp > 0
        assert await echo_once(tcp, b"hello from the cli") == b"hello from the cli"
        client = await udp_client(udp)
        client.send(b"datagram")
        assert await client.recv() == b"datagram"
        client.close()
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0
    assert "received SIGTERM, draining (up to 2.0 s)" in proc.stderr
    final = re.findall(r"stats: (active=.*)", proc.stderr)[-1]
    assert final.startswith("active=0 accepted=1 ")
    assert "udp_in=1 udp_out=1 " in final


async def test_listening_line_matches_snserver_exactly() -> None:
    args = ("--tcp-port", "0", "--udp-port", "-1", "--workers", "3", "--in-process")
    async with echo_server(*args) as (proc, tcp, udp):
        assert udp == -1
        assert tcp > 0
        proc.signal(signal.SIGINT)
        assert await proc.wait() == 0


async def test_settings_from_the_environment() -> None:
    env = {
        "SHARDNET_ECHO_TCP_PORT": "0",
        "SHARDNET_ECHO_UDP_PORT": "-1",
        "SHARDNET_ECHO_WORKERS": "2",
        "SHARDNET_ECHO_IN_PROCESS": "true",
        "SHARDNET_ECHO_IDLE": "200ms",
    }
    async with echo_server(env=env) as (proc, tcp, _):
        reader, writer = await connect(tcp)
        assert await read_until_eof(reader) == b""
        writer.close()
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0
    assert " timeouts=1 " in proc.stderr


async def test_settings_from_a_config_file(tmp_path: Path) -> None:
    path = tmp_path / "echo.toml"
    path.write_text(
        "[echo]\n"
        "tcp_port = 0\n"
        "udp_port = -1\n"
        "workers = 1\n"
        "max_conns = 1\n"
        'log_level = "warn"\n'
    )
    async with echo_server("--config", str(path)) as (proc, tcp, _):
        _, held = await connect(tcp)
        reader, writer = await connect(tcp)
        # The worker is full: the second connection is closed at once.
        with contextlib.suppress(ConnectionResetError):
            assert await read_until_eof(reader) == b""
        writer.close()
        held.close()
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0
    assert "INFO" not in proc.stderr


async def test_periodic_stats_lines() -> None:
    args = ("--tcp-port", "0", "--udp-port", "-1", "--workers", "1")
    async with echo_server(*args, "--stats-interval", "50ms") as (proc, tcp, _):
        await echo_once(tcp, b"abc")
        await proc.wait_stderr("in=3 out=3")
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0


async def test_metrics_endpoint_reports_every_worker() -> None:
    args = ("--tcp-port", "0", "--udp-port", "-1", "--workers", "2")
    async with echo_server(*args, "--metrics-port", "0") as (proc, tcp, _):
        await proc.wait_stderr("metrics on http://")
        found = re.search(r"metrics on http://[\d.]+:(\d+)/metrics", proc.stderr)
        assert found
        await echo_once(tcp, b"metrics")
        reader, writer = await connect(int(found[1]))
        writer.write(b"GET /metrics HTTP/1.1\r\n\r\n")
        body = (await read_until_eof(reader)).decode()
        writer.close()
        assert 'shardnet_worker_up{worker="0"} 1' in body
        assert 'shardnet_worker_up{worker="1"} 1' in body
        sent = re.findall(r'shardnet_sent_bytes_total\{worker="\d"\} (\d+)', body)
        assert sum(map(int, sent)) == 7
        reader, writer = await connect(int(found[1]))
        writer.write(b"GET /healthz HTTP/1.1\r\n\r\n")
        assert (await read_until_eof(reader)).startswith(b"HTTP/1.1 200 OK")
        writer.close()
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0


async def test_port_in_use_fails_with_status_1() -> None:
    holder = socket.socket()
    holder.bind((HOST, 0))
    holder.listen()
    port = str(holder.getsockname()[1])
    try:
        proc = await ServerProcess.start(
            ["-m", "shardnet", "echo", "--host", HOST, "--tcp-port", port,
             "--udp-port", "-1", "--in-process"]
        )  # fmt: skip
        try:
            assert await proc.wait() == 1
        finally:
            await proc.close()
    finally:
        holder.close()
    assert "cannot create server" in proc.stderr


def test_bad_options_exit_with_status_2(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["--workers", "-3"]) == 2
    assert "workers" in capsys.readouterr().err
    assert cli.main(["--drain", "forever"]) == 2
    assert cli.main(["--config", "/nonexistent.toml"]) == 2


def test_make_runtime_passes_the_supervision_settings() -> None:
    config = EchoConfig(workers=2, max_restarts=1, restart_window=5.0)
    runtime = cli.make_runtime(config)
    assert isinstance(runtime, Supervisor)
    assert runtime.restart_policy == RestartPolicy(max_restarts=1, window=5.0)
    assert isinstance(cli.make_runtime(EchoConfig(in_process=True)), Server)


def test_help(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as info:
        cli.main(["--help"])
    assert info.value.code == 0
    out = capsys.readouterr().out
    assert out.startswith("usage: shardnet echo")
    for flag in ("--tcp-port", "--udp-port", "--workers", "--max-conns", "--idle",
                 "--max-pending-in", "--drain", "--stats-interval",
                 "--metrics-port", "--config"):  # fmt: skip
        assert flag in out


async def test_large_echo_through_forked_workers() -> None:
    args = ("--tcp-port", "0", "--udp-port", "-1", "--workers", "2")
    async with echo_server(*args) as (proc, tcp, _):
        payload = bytes(range(256)) * 8192
        reader, writer = await connect(tcp)

        async def send() -> None:
            writer.write(payload)
            await writer.drain()
            writer.write_eof()

        sender = asyncio.create_task(send())
        assert await read_until_eof(reader, within=20) == payload
        await sender
        writer.close()
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0


async def test_sighup_recycles_the_worker_processes() -> None:
    async with echo_server("--tcp-port", "0", "--workers", "2") as (proc, tcp, _):
        assert await echo_once(tcp, b"before") == b"before"
        proc.signal(signal.SIGHUP)
        await proc.wait_stderr("recycled 2 workers")
        assert proc.stderr.count("recycled: pid") == 2
        assert await echo_once(tcp, b"after") == b"after"
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0
    final = re.findall(r"stats: (active=.*)", proc.stderr)[-1]
    assert final.startswith("active=0 accepted=2 ")


async def test_sighup_is_harmless_in_process() -> None:
    args = ("--tcp-port", "0", "--workers", "1", "--in-process")
    async with echo_server(*args) as (proc, tcp, _):
        proc.signal(signal.SIGHUP)
        await proc.wait_stderr("no worker processes to recycle")
        assert await echo_once(tcp, b"still here") == b"still here"
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0
