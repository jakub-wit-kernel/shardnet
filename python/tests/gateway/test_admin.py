# SPDX-License-Identifier: Apache-2.0
"""The admin API: /status, /metrics, /reload and /healthz."""

from __future__ import annotations

import asyncio
import contextlib
import json
import tomllib
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

from shardnet.gateway.config import load_config, parse_config
from shardnet.gateway.service import GatewayService
from shardnet.http.agent import HttpClient
from shardnet.http.message import Request, Response
from shardnet.runtime.metrics import CONTENT_TYPE

from .helpers import TIMEOUT, client, upstream_server, upstream_toml, wait_for


def config_text(port: int, admin: bool = True) -> str:
    admin_table = (
        '[admin]\naddress = "127.0.0.1:0"\n' if admin else "[admin]\nenabled = false\n"
    )
    return (
        '[[listeners]]\naddress = "127.0.0.1:0"\n'
        + admin_table
        + upstream_toml(
            "u",
            port,
            extra="[upstreams.circuit_breaker]\nfailure_threshold = 3\n",
        )
        + '[[routes]]\nname = "r"\nupstream = "u"\npath_prefix = "/api"\n'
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


async def hello(request: Request) -> Response:
    return Response(b"hello")


async def get_json(http: HttpClient, url: str) -> tuple[int, Any]:
    response = await http.get(url)
    return response.status, json.loads(await response.read())


async def test_status_reports_routes_upstreams_and_endpoints(tmp_path: Path) -> None:
    async with (
        upstream_server(hello) as up,
        running(tmp_path / "g.toml", config_text(up.port)) as svc,
        client() as http,
    ):
        response = await http.get(f"http://127.0.0.1:{svc.ports[0]}/api/x")
        assert await response.read() == b"hello"
        status, body = await get_json(http, f"http://127.0.0.1:{svc.admin_port}/status")
        upstream_address = f"127.0.0.1:{up.port}"
    assert status == 200
    assert body["generation"] == 1
    assert body["listeners"] == svc.ports
    assert body["draining"] is False
    assert [r["name"] for r in body["routes"]] == ["r"]
    assert body["routes"][0]["path_prefix"] == "/api"
    (upstream,) = body["upstreams"]
    assert upstream["name"] == "u"
    assert upstream["circuit_breaker"]["state"] == "closed"
    (endpoint,) = upstream["endpoints"]
    assert endpoint["address"] == upstream_address
    assert endpoint["healthy"] is True
    assert endpoint["requests"] == 1
    assert endpoint["connections"]["opened"] == 1


async def test_metrics_are_prometheus_text(tmp_path: Path) -> None:
    async with (
        upstream_server(hello) as up,
        running(tmp_path / "g.toml", config_text(up.port)) as svc,
        client() as http,
    ):
        for path in ("/api/a", "/api/b", "/nowhere"):
            response = await http.get(f"http://127.0.0.1:{svc.ports[0]}{path}")
            await response.read()
        response = await http.get(f"http://127.0.0.1:{svc.admin_port}/metrics")
        text = (await response.read()).decode()
        endpoint = f"127.0.0.1:{up.port}"
    assert response.headers.get("Content-Type") == CONTENT_TYPE
    assert 'gateway_requests_total{route="r",status_class="2xx",upstream="u"} 2' in text
    assert 'gateway_requests_total{route="-",status_class="4xx",upstream="-"} 1' in text
    assert 'gateway_request_duration_seconds_count{route="r"} 2' in text
    assert f'gateway_endpoint_available{{upstream="u",endpoint="{endpoint}"}} 1' in text


async def test_reload_endpoint(tmp_path: Path) -> None:
    path = tmp_path / "g.toml"
    async with (
        upstream_server(hello) as up,
        running(path, config_text(up.port)) as svc,
        client() as http,
    ):
        admin = f"http://127.0.0.1:{svc.admin_port}"
        response = await http.post(admin + "/reload")
        assert response.status == 200
        assert json.loads(await response.read()) == {
            "ok": True,
            "generation": 2,
            "error": None,
        }

        write(path, config_text(up.port) + 'unknown_key = "?"\n')
        response = await http.post(admin + "/reload")
        assert response.status == 422
        body = json.loads(await response.read())
        assert body["ok"] is False
        assert body["generation"] == 2
        assert "unknown_key" in body["error"]

        response = await http.get(admin + "/reload")
        assert response.status == 405
        assert "POST" in (response.headers.get("Allow") or "")
        await response.read()
        response = await http.get(admin + "/nope")
        assert response.status == 404
        await response.read()


async def test_healthz_turns_503_while_draining(tmp_path: Path) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()

    async def slow(request: Request) -> Response:
        entered.set()
        await release.wait()
        return Response(b"done")

    path = tmp_path / "g.toml"
    write(path, config_text(1))
    async with upstream_server(slow) as up:
        write(path, config_text(up.port))
        service = GatewayService(load_config(path), config_path=path)
        await service.start()
        admin = f"http://127.0.0.1:{service.admin_port}/healthz"
        async with client() as http, client() as probe:
            status, body = await get_json(probe, admin)
            assert (status, body) == (200, {"status": "ok", "generation": 1})

            pending = asyncio.create_task(
                http.get(f"http://127.0.0.1:{service.ports[0]}/api/slow")
            )
            await asyncio.wait_for(entered.wait(), TIMEOUT)
            stopping = asyncio.create_task(service.stop(5.0))
            await wait_for(lambda: service.draining)
            async with client() as late:
                status, body = await get_json(late, admin)
            assert (status, body) == (503, {"status": "draining"})
            release.set()
            response = await asyncio.wait_for(pending, TIMEOUT)
            assert await response.read() == b"done"
            await asyncio.wait_for(stopping, TIMEOUT)


async def test_admin_api_can_be_disabled() -> None:
    service = GatewayService(parse_config(tomllib.loads(config_text(1, admin=False))))
    assert service.admin is None
    assert service.admin_port is None
