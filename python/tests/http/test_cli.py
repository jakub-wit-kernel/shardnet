# SPDX-License-Identifier: Apache-2.0
"""``shardnet http serve`` run as a real process."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import sys
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from shardnet.common.netutil import bind_tcp
from shardnet.http.agent import HttpClient, connect_websocket
from shardnet.http.cli import main

from .helpers import TIMEOUT, open_client

START_TIMEOUT = 15.0


class ServeProcess:
    """A running ``shardnet http serve`` and the port it reported."""

    def __init__(self, process: asyncio.subprocess.Process, port: int) -> None:
        self.process = process
        self.port = port

    @property
    def base(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    async def terminate(self) -> int:
        """Send SIGTERM and wait for the exit status."""
        self.process.send_signal(signal.SIGTERM)
        return await asyncio.wait_for(self.process.wait(), START_TIMEOUT)

    async def stderr(self) -> str:
        assert self.process.stderr is not None
        data = await asyncio.wait_for(self.process.stderr.read(), START_TIMEOUT)
        return data.decode()


@contextlib.asynccontextmanager
async def serve_process(*args: str) -> AsyncIterator[ServeProcess]:
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "shardnet",
        "http",
        "serve",
        "--port",
        "0",
        *args,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        assert process.stdout is not None
        line = await asyncio.wait_for(process.stdout.readline(), START_TIMEOUT)
        text = line.decode().strip()
        assert text.startswith("listening http="), text
        yield ServeProcess(process, int(text.removeprefix("listening http=")))
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


@pytest.fixture
def site(tmp_path: Path) -> Path:
    (tmp_path / "hello.txt").write_text("hello from disk\n")
    (tmp_path / "docs").mkdir()
    (tmp_path / "docs" / "a.md").write_text("# a\n")
    return tmp_path


async def test_serves_files_health_and_websocket_then_stops(site: Path) -> None:
    async with serve_process("--root", str(site), "--access-log") as proc:
        async with HttpClient() as client:
            response = await client.get(proc.base + "/hello.txt")
            assert response.status == 200
            assert await response.text() == "hello from disk\n"
            health = await client.get(proc.base + "/healthz")
            assert (await health.json())["status"] == "ok"
            assert health.headers.get("Cache-Control") == "no-store"
            missing = await client.get(proc.base + "/docs/")
            assert missing.status == 404
            await missing.discard()
        ws = await connect_websocket(f"ws://127.0.0.1:{proc.port}/ws/echo")
        await ws.send("ping")
        assert await ws.recv() == "ping"
        await ws.close()
        assert await proc.terminate() == 0
        log = await proc.stderr()
    assert '"GET /hello.txt HTTP/1.1" 200 16' in log
    assert "received SIGTERM, draining" in log


async def test_listing_flag_enables_directory_pages(site: Path) -> None:
    async with serve_process("--root", str(site), "--listing") as proc:
        async with HttpClient() as client:
            response = await client.get(proc.base + "/docs/")
            assert response.status == 200
            assert "a.md" in await response.text()
        assert await proc.terminate() == 0


async def test_without_root_only_builtin_routes_exist() -> None:
    async with serve_process() as proc:
        async with HttpClient() as client:
            assert (await client.get(proc.base + "/healthz")).status == 200
            response = await client.get(proc.base + "/index.html")
            assert response.status == 404
            await response.discard()
        assert await proc.terminate() == 0


async def test_sigterm_closes_idle_keep_alive_connections() -> None:
    async with (
        serve_process("--drain", "5s") as proc,
        open_client(proc.port) as raw,
    ):
        response = await raw.request(b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n")
        assert response.status == 200
        assert await proc.terminate() == 0
        assert await raw.read_eof() == b""


async def test_max_body_limit_is_applied() -> None:
    async with serve_process("--max-body", "1KiB") as proc:
        async with open_client(proc.port) as raw:
            response = await raw.request(
                b"POST /healthz HTTP/1.1\r\nHost: x\r\nContent-Length: 4096\r\n\r\n"
            )
            assert response.status == 413
        assert await proc.terminate() == 0


async def test_sigint_also_drains() -> None:
    async with serve_process() as proc:
        proc.process.send_signal(signal.SIGINT)
        code = await asyncio.wait_for(proc.process.wait(), TIMEOUT)
        assert code == 0


def test_missing_root_is_a_usage_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["serve", "--root", str(tmp_path / "nope")]) == 2
    assert "is not a directory" in capsys.readouterr().err


def test_port_in_use_fails_cleanly(capsys: pytest.CaptureFixture[str]) -> None:
    with bind_tcp("127.0.0.1", 0, reuse_port=False) as taken:
        port = taken.getsockname()[1]
        assert main(["serve", "--port", str(port)]) == 1
    assert "shardnet http:" in capsys.readouterr().err


def test_bad_option_values_are_rejected(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as info:
        main(["serve", "--max-body", "lots"])
    assert info.value.code == 2
    with pytest.raises(SystemExit):
        main(["serve", "--drain", "soon"])
    with pytest.raises(SystemExit):
        main([])
    assert "usage: shardnet http" in capsys.readouterr().err


async def healthz_pid(port: int) -> int:
    """Ask /healthz on a fresh connection which process answered."""
    async with open_client(port) as raw:
        response = await raw.request(
            b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
        )
    assert response.status == 200
    pid: int = json.loads(response.body)["pid"]
    return pid


def process_exists(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


async def test_workers_share_the_port_and_stop_together() -> None:
    async with serve_process("--workers", "3") as proc:
        pids: set[int] = set()
        # SO_REUSEPORT hashes each new connection to a worker; a few
        # dozen connections reach more than one of three workers.
        for _ in range(200):
            pids.add(await healthz_pid(proc.port))
            if len(pids) == 3:
                break
        assert len(pids) >= 2
        assert await proc.terminate() == 0
        log = await proc.stderr()
    assert not any(process_exists(pid) for pid in pids)
    assert "[w1]" in log
    assert "[w2]" in log


async def test_worker_drains_when_the_supervisor_pipe_closes() -> None:
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "shardnet",
        "http",
        "serve",
        "--port",
        "0",
        "--worker-tag",
        "w7",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        assert process.stdout is not None
        assert process.stdin is not None
        line = await asyncio.wait_for(process.stdout.readline(), START_TIMEOUT)
        port = int(line.decode().strip().removeprefix("listening http="))
        assert await healthz_pid(port) == process.pid
        process.stdin.close()
        assert await asyncio.wait_for(process.wait(), START_TIMEOUT) == 0
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


def test_worker_count_must_be_positive(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit):
        main(["serve", "--workers", "0"])
    assert "must be at least 1" in capsys.readouterr().err
