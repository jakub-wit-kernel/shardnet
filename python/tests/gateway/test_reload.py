# SPDX-License-Identifier: Apache-2.0
"""Configuration reload: atomic swap, in-flight requests, failed reloads."""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import tomllib
from collections.abc import AsyncIterator
from pathlib import Path

from shardnet.gateway.config import load_config, parse_config
from shardnet.gateway.service import GatewayService
from shardnet.http.message import Request, Response

from .helpers import TIMEOUT, client, upstream_server, upstream_toml, wait_for


def config_text(port: int, extra: str = "", listener: str = "") -> str:
    return (
        f'[[listeners]]\naddress = "127.0.0.1:0"\n{listener}'
        + "[admin]\nenabled = false\n"
        + upstream_toml("u", port, extra=extra)
        + '[[routes]]\nname = "r"\nupstream = "u"\n'
    )


def write(path: Path, text: str) -> None:
    path.write_text(text)


@contextlib.asynccontextmanager
async def running(path: Path, text: str) -> AsyncIterator[GatewayService]:
    write(path, text)
    service = GatewayService(load_config(path), config_path=path)
    await service.start()
    try:
        yield service
    finally:
        await service.stop(1.0)


async def test_reload_switches_new_requests_while_old_ones_finish(
    tmp_path: Path,
) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()

    async def old_upstream(request: Request) -> Response:
        if request.raw_path == "/slow":
            entered.set()
            await release.wait()
        return Response(b"old")

    async def new_upstream(request: Request) -> Response:
        return Response(b"new")

    path = tmp_path / "gateway.toml"
    async with (
        upstream_server(old_upstream) as old,
        upstream_server(new_upstream) as new,
        running(path, config_text(old.port)) as svc,
        client() as http,
    ):
        url = f"http://127.0.0.1:{svc.ports[0]}"
        before = svc.current()
        slow = asyncio.create_task(http.get(url + "/slow"))
        await asyncio.wait_for(entered.wait(), TIMEOUT)

        write(path, config_text(new.port))
        result = await svc.reload()
        assert result.ok
        assert result.generation == 2
        assert svc.current() is not before

        response = await http.get(url + "/")
        assert await response.read() == b"new"

        release.set()
        response = await asyncio.wait_for(slow, TIMEOUT)
        assert response.status == 200
        assert await response.read() == b"old"
        assert all(pool.retired for pool in before.pools.values())
        text = svc.metrics.render()
    assert 'gateway_config_reloads_total{result="ok"} 1' in text
    assert "gateway_config_generation 2" in text


async def test_failed_reload_keeps_the_running_config(tmp_path: Path) -> None:
    async def hello(request: Request) -> Response:
        return Response(b"hello")

    path = tmp_path / "gateway.toml"
    async with (
        upstream_server(hello) as up,
        running(path, config_text(up.port)) as svc,
        client() as http,
    ):
        before = svc.current()
        write(path, config_text(up.port).replace('upstream = "u"', 'upstream = "x"'))
        result = await svc.reload()
        assert not result.ok
        assert result.generation == 1
        assert result.error is not None
        assert "'x'" in result.error
        assert svc.current() is before

        write(path, "not = [valid")
        result = await svc.reload()
        assert not result.ok
        assert result.error is not None
        assert "invalid TOML" in result.error

        path.unlink()
        assert not (await svc.reload()).ok

        response = await http.get(f"http://127.0.0.1:{svc.ports[0]}/")
        assert await response.read() == b"hello"
        text = svc.metrics.render()
    assert 'gateway_config_reloads_total{result="error"} 3' in text


async def test_reload_without_a_file_reports_an_error() -> None:
    service = GatewayService(parse_config(tomllib.loads(config_text(1))))
    result = await service.reload()
    assert not result.ok
    assert result.as_dict() == {
        "ok": False,
        "generation": 1,
        "error": "config: no config file to reload from",
    }


async def test_health_state_survives_a_reload(tmp_path: Path) -> None:
    async def hello(request: Request) -> Response:
        return Response(b"hello")

    path = tmp_path / "gateway.toml"
    async with (
        upstream_server(hello) as up,
        upstream_server(hello) as extra,
        running(path, config_text(up.port)) as svc,
    ):
        kept = svc.current().upstreams["u"].endpoints[0]
        kept.healthy = False
        text = config_text(up.port).replace(
            f'{{ address = "127.0.0.1:{up.port}" }}',
            f'{{ address = "127.0.0.1:{up.port}" }}, '
            f'{{ address = "127.0.0.1:{extra.port}" }}',
        )
        write(path, text)
        assert (await svc.reload()).ok
        first, added = svc.current().upstreams["u"].endpoints
        assert first is kept
        assert not first.healthy
        assert added.healthy


async def test_reload_applies_listener_settings_but_not_addresses(
    tmp_path: Path,
) -> None:
    async def hello(request: Request) -> Response:
        return Response(b"hello")

    path = tmp_path / "gateway.toml"
    async with (
        upstream_server(hello) as up,
        running(path, config_text(up.port)) as svc,
    ):
        port = svc.ports[0]
        write(path, config_text(up.port, listener="max_requests = 2\n"))
        assert (await svc.reload()).ok
        assert svc.listeners[0].config.max_requests == 2

        moved = config_text(up.port, listener="max_requests = 9\n").replace(
            "127.0.0.1:0", "127.0.0.1:1"
        )
        write(path, moved)
        assert (await svc.reload()).ok
        assert svc.ports == [port]
        assert svc.listeners[0].config.max_requests == 2


async def test_sighup_reloads_the_config_file(tmp_path: Path) -> None:
    async def hello(request: Request) -> Response:
        return Response(b"hello")

    path = tmp_path / "gateway.toml"
    write(path, config_text(1))
    service = GatewayService(load_config(path), config_path=path, reload_on_sighup=True)
    await service.start()
    try:
        async with upstream_server(hello) as up, client() as http:
            write(path, config_text(up.port))
            os.kill(os.getpid(), signal.SIGHUP)
            await wait_for(lambda: service.current().generation == 2)
            response = await http.get(f"http://127.0.0.1:{service.ports[0]}/")
            assert await response.read() == b"hello"
    finally:
        await service.stop(1.0)
    # The handler is gone again: SIGHUP's default action would end the
    # test run, so check the loop's own record instead of sending one.
    loop = asyncio.get_running_loop()
    assert not loop.remove_signal_handler(signal.SIGHUP)
