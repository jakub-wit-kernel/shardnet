# SPDX-License-Identifier: Apache-2.0
"""``RuntimeService``: stats logging and the metrics endpoint around a runtime."""

from __future__ import annotations

import io
import json
import re
import socket

import pytest

from shardnet.common.lifecycle import Service
from shardnet.common.log import configure_logging
from shardnet.runtime.config import RuntimeConfig
from shardnet.runtime.echo import EchoHandler
from shardnet.runtime.server import Server
from shardnet.runtime.service import Runtime, RuntimeService
from shardnet.runtime.supervisor import Supervisor

from .netutil import HOST, connect, echo_once, eventually, read_until_eof


def make(**kwargs: object) -> RuntimeService:
    server = Server(EchoHandler(), RuntimeConfig(host=HOST, workers=2))
    return RuntimeService(server, **kwargs)  # type: ignore[arg-type]


def test_both_runtimes_satisfy_the_protocol() -> None:
    cfg = RuntimeConfig()
    assert isinstance(Server(EchoHandler(), cfg), Runtime)
    assert isinstance(Supervisor(EchoHandler(), cfg), Runtime)
    assert isinstance(make(), Service)


async def test_serves_and_reports_ports() -> None:
    svc = make()
    await svc.start()
    try:
        assert svc.nworkers == 2
        assert svc.udp_port == -1
        assert svc.metrics_port == -1
        assert await echo_once(svc.tcp_port, b"svc") == b"svc"
        stats = await svc.stats()
        assert stats.accepted == 1
    finally:
        await svc.stop(1.0)


async def test_logs_stats_periodically_and_at_exit(log_stream: io.StringIO) -> None:
    svc = make(stats_interval=0.02)
    await svc.start()
    try:
        await echo_once(svc.tcp_port, b"x")
        await eventually(
            lambda: "accepted=1" in log_stream.getvalue(), what="stats line"
        )
    finally:
        await svc.stop(1.0)
    lines = re.findall(r"stats: active=\d+ accepted=\d+ .*", log_stream.getvalue())
    assert len(lines) >= 2
    assert lines[-1].startswith("stats: active=0 accepted=1 ")


async def test_json_logs_carry_the_stats_as_fields() -> None:
    stream = io.StringIO()
    configure_logging("info", "json", stream=stream)
    try:
        svc = make(stats_interval=0.02)
        await svc.start()
        try:
            await echo_once(svc.tcp_port, b"x")
            await eventually(
                lambda: '"accepted": 1' in stream.getvalue(), what="stats record"
            )
        finally:
            await svc.stop(1.0)
    finally:
        configure_logging("warn", stream=io.StringIO())
    records = [json.loads(line) for line in stream.getvalue().splitlines()]
    stats = [r for r in records if "stats" in r]
    assert not stats[0]["final"]
    assert stats[-1]["final"]
    assert stats[-1]["stats"]["accepted"] == 1
    assert stats[-1]["stats"]["bytes_in"] == 1
    assert stats[-1]["msg"].startswith("stats: active=0 accepted=1 ")


async def test_no_periodic_logging_by_default(log_stream: io.StringIO) -> None:
    svc = make()
    await svc.start()
    await svc.stop()
    assert log_stream.getvalue().count("stats: ") == 1


async def test_metrics_endpoint_reflects_live_counters() -> None:
    svc = make(metrics_host=HOST, metrics_port=0)
    await svc.start()
    try:
        assert svc.metrics_port > 0
        await echo_once(svc.tcp_port, b"0123456789")
        reader, writer = await connect(svc.metrics_port)
        writer.write(b"GET /metrics HTTP/1.1\r\nHost: test\r\n\r\n")
        response = (await read_until_eof(reader)).decode()
        writer.close()
        assert response.startswith("HTTP/1.1 200 OK\r\n")
        received = re.findall(
            r'shardnet_received_bytes_total\{worker="(\d)"\} (\d+)', response
        )
        assert sorted(w for w, _ in received) == ["0", "1"]
        assert sum(int(n) for _, n in received) == 10
        assert "shardnet_connection_duration_seconds_bucket" in response
        assert "shardnet_worker_up" not in response
        reader, writer = await connect(svc.metrics_port)
        writer.write(b"GET /healthz HTTP/1.1\r\n\r\n")
        assert (await read_until_eof(reader)).endswith(b"\r\n\r\nok\n")
        writer.close()
    finally:
        await svc.stop()
    assert svc.metrics_port == -1


async def test_metrics_bind_failure_stops_the_runtime() -> None:
    taken = socket.socket()
    taken.bind((HOST, 0))
    taken.listen()
    try:
        svc = make(metrics_host=HOST, metrics_port=taken.getsockname()[1])
        with pytest.raises(OSError, match="in use"):
            await svc.start()
        port = svc.tcp_port
        with pytest.raises(ConnectionRefusedError):
            await connect(port)
    finally:
        taken.close()


async def test_health_follows_the_service_lifecycle() -> None:
    svc = make()
    assert not svc.healthy()
    await svc.start()
    assert svc.healthy()
    await svc.stop()
    assert not svc.healthy()
