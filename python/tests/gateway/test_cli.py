# SPDX-License-Identifier: Apache-2.0
"""``shardnet gateway``: ``check`` in-process, ``serve`` as a real process."""

from __future__ import annotations

import asyncio
import contextlib
import json
import signal
import sys
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from shardnet.common.netutil import bind_tcp
from shardnet.gateway.cli import main
from shardnet.http.message import Request, Response

from .helpers import TIMEOUT, client, upstream_server, upstream_toml

START_TIMEOUT = 15.0

CHECK_CONFIG = """
[[listeners]]
address = "127.0.0.1:8080"

[admin]
address = "127.0.0.1:9901"

[[upstreams]]
name = "api"
balancer = "least_connections"
endpoints = [{ address = "10.0.0.1:80" }, { address = "10.0.0.2:80" }]

[[upstreams]]
name = "site"
endpoints = [{ address = "10.0.0.3:80" }]

[[routes]]
name = "users"
upstream = "api"
hosts = ["api.example.com"]
methods = ["GET", "POST"]
path_prefix = "/v1/users"
strip_prefix = true
headers = { x-tenant = "*" }

[[routes]]
name = "site"
upstream = "site"
"""


def write(path: Path, text: str) -> None:
    path.write_text(text)


def test_check_prints_the_route_table(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "gateway.toml"
    write(path, CHECK_CONFIG)
    assert main(["check", "--config", str(path)]) == 0
    out = capsys.readouterr().out
    lines = out.splitlines()
    assert lines[0] == "config ok: 2 route(s), 2 upstream(s)"
    assert lines[1] == "listeners: 127.0.0.1:8080"
    assert lines[2] == "admin: 127.0.0.1:9901"
    header, users, site = lines[4:]
    assert header.split() == [
        "#",
        "ROUTE",
        "HOSTS",
        "METHODS",
        "PATH",
        "HEADERS",
        "REWRITE",
        "UPSTREAM",
    ]
    assert users.split()[:6] == [
        "1",
        "users",
        "api.example.com",
        "GET,POST",
        "/v1/users/*",
        "x-tenant=*",
    ]
    assert "strip prefix" in users
    assert users.endswith("api (least_connections, 2 endpoints)")
    assert site.split()[:6] == ["2", "site", "*", "*", "/*", "-"]
    # Columns line up: every row starts its upstream at the same offset.
    column = header.index("UPSTREAM")
    assert users.index("api (") == site.index("site (") == column


@pytest.mark.parametrize(
    ("text", "message"),
    [
        (CHECK_CONFIG.replace('upstream = "site"', 'upstream = "nope"'), "nope"),
        (CHECK_CONFIG + "[oops\n", "invalid TOML"),
        (CHECK_CONFIG.replace('"least_connections"', '"fastest"'), "balancer"),
    ],
)
def test_check_reports_invalid_configs(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], text: str, message: str
) -> None:
    path = tmp_path / "gateway.toml"
    write(path, text)
    assert main(["check", "--config", str(path)]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err.startswith("shardnet gateway: ")
    assert message in captured.err
    assert captured.err.count("\n") == 1


def test_check_reports_a_missing_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["check", "--config", str(tmp_path / "missing.toml")]) == 1
    assert "config file not found" in capsys.readouterr().err


def test_usage_errors_exit_2(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as raised:
        main(["serve"])
    assert raised.value.code == 2
    assert "shardnet gateway serve" in capsys.readouterr().err


class GatewayProcess:
    """A running ``shardnet gateway serve`` and the ports it reported."""

    def __init__(self, process: asyncio.subprocess.Process, line: str) -> None:
        self.process = process
        fields = dict(part.split("=", 1) for part in line.split()[1:])
        self.port = int(fields["gateway"])
        self.admin = fields["admin"]

    async def signal(self, sig: signal.Signals) -> None:
        self.process.send_signal(sig)

    async def wait(self) -> int:
        return await asyncio.wait_for(self.process.wait(), START_TIMEOUT)


@contextlib.asynccontextmanager
async def gateway_process(*args: str) -> AsyncIterator[GatewayProcess]:
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "shardnet",
        "gateway",
        "serve",
        *args,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        assert process.stdout is not None
        line = await asyncio.wait_for(process.stdout.readline(), START_TIMEOUT)
        text = line.decode().strip()
        assert text.startswith("listening gateway="), text
        yield GatewayProcess(process, text)
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


def serve_config(port: int, *, admin: bool = False, listen: int = 0) -> str:
    admin_table = (
        '[admin]\naddress = "127.0.0.1:0"\n' if admin else "[admin]\nenabled = false\n"
    )
    return (
        f'drain = "5s"\n[[listeners]]\naddress = "127.0.0.1:{listen}"\n'
        + admin_table
        + upstream_toml("u", port)
        + '[[routes]]\nname = "r"\nupstream = "u"\n'
    )


async def test_serve_proxies_and_drains_on_sigterm(tmp_path: Path) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()

    async def slow(request: Request) -> Response:
        entered.set()
        await release.wait()
        return Response(b"drained")

    path = tmp_path / "gateway.toml"
    async with upstream_server(slow) as up:
        write(path, serve_config(up.port))
        async with (
            gateway_process("--config", str(path), "--admin-port", "0") as gw,
            client() as http,
        ):
            assert gw.admin != "-"
            health = await http.get(f"http://127.0.0.1:{gw.admin}/healthz")
            assert json.loads(await health.read())["status"] == "ok"

            pending = asyncio.create_task(http.get(f"http://127.0.0.1:{gw.port}/"))
            await asyncio.wait_for(entered.wait(), TIMEOUT)
            await gw.signal(signal.SIGTERM)
            release.set()
            response = await asyncio.wait_for(pending, TIMEOUT)
            assert response.status == 200
            assert await response.read() == b"drained"
            assert await gw.wait() == 0


async def test_serve_reloads_on_sighup(tmp_path: Path) -> None:
    async def old(request: Request) -> Response:
        return Response(b"old")

    async def new(request: Request) -> Response:
        return Response(b"new")

    path = tmp_path / "gateway.toml"
    async with upstream_server(old) as first, upstream_server(new) as second:
        write(path, serve_config(first.port, admin=True))
        async with gateway_process("--config", str(path)) as gw, client() as http:
            url = f"http://127.0.0.1:{gw.port}/"
            response = await http.get(url)
            assert await response.read() == b"old"

            write(path, serve_config(second.port, admin=True))
            await gw.signal(signal.SIGHUP)
            status_url = f"http://127.0.0.1:{gw.admin}/status"
            loop = asyncio.get_running_loop()
            deadline = loop.time() + TIMEOUT
            while True:
                status = json.loads(await (await http.get(status_url)).read())
                if status["generation"] == 2:
                    break
                assert loop.time() < deadline, "SIGHUP did not reload in time"
                await asyncio.sleep(0.01)
            response = await http.get(url)
            assert await response.read() == b"new"
            await gw.signal(signal.SIGTERM)
            assert await gw.wait() == 0


async def run_serve(*args: str) -> tuple[int, str]:
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "shardnet",
        "gateway",
        "serve",
        *args,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    _, err = await asyncio.wait_for(process.communicate(), START_TIMEOUT)
    assert process.returncode is not None
    return process.returncode, err.decode()


async def test_serve_refuses_an_invalid_config(tmp_path: Path) -> None:
    path = tmp_path / "gateway.toml"
    write(path, serve_config(1).replace('upstream = "u"', 'upstream = "v"'))
    code, err = await run_serve("--config", str(path))
    assert code == 1
    assert "routes[0].upstream" in err
    assert "Traceback" not in err


async def test_serve_reports_a_listen_address_in_use(tmp_path: Path) -> None:
    with bind_tcp("127.0.0.1", 0, reuse_port=False) as taken:
        port = taken.getsockname()[1]
        path = tmp_path / "gateway.toml"
        write(path, serve_config(1, listen=port))
        code, err = await run_serve("--config", str(path))
    assert code == 1
    assert "cannot start the gateway" in err
    assert "Traceback" not in err
