# SPDX-License-Identifier: Apache-2.0
"""``RuntimeExporter``: worker stats as Prometheus series."""

from __future__ import annotations

from collections.abc import Sequence

from shardnet.common.histogram import Histogram as LogLinear
from shardnet.runtime.config import RuntimeConfig
from shardnet.runtime.echo import EchoHandler
from shardnet.runtime.exporter import STATS_METRICS, RuntimeExporter
from shardnet.runtime.metrics import Registry
from shardnet.runtime.server import Server
from shardnet.runtime.stats import Stats, WorkerReport
from shardnet.runtime.supervisor import WorkerInfo

from .netutil import HOST, echo_once, eventually


def test_every_stats_field_is_exported_once() -> None:
    assert [m.field for m in STATS_METRICS] == list(Stats.field_names())
    names = [m.name for m in STATS_METRICS]
    assert len(set(names)) == len(names)
    for m in STATS_METRICS:
        assert m.name.endswith("_total") == (m.kind == "counter")


def test_renders_one_series_per_worker() -> None:
    reg = Registry()
    exporter = RuntimeExporter()
    exporter.install(reg)
    exporter.update(
        [
            WorkerReport(Stats(accepted=3, active=1)),
            WorkerReport(Stats(accepted=4, pending_out=10)),
        ]
    )
    text = reg.render()
    assert "# TYPE shardnet_connections_accepted_total counter\n" in text
    assert 'shardnet_connections_accepted_total{worker="0"} 3\n' in text
    assert 'shardnet_connections_accepted_total{worker="1"} 4\n' in text
    assert "# TYPE shardnet_connections_active gauge\n" in text
    assert 'shardnet_pending_output_bytes{worker="1"} 10\n' in text


def test_nothing_to_report_yet_still_declares_families() -> None:
    reg = Registry()
    RuntimeExporter(namespace="echo").install(reg)
    text = reg.render()
    assert "# TYPE echo_connections_accepted_total counter\n" in text
    assert "worker=" not in text


async def test_refresh_pulls_from_the_source() -> None:
    calls = 0

    async def source() -> Sequence[WorkerReport]:
        nonlocal calls
        calls += 1
        return [WorkerReport(Stats(udp_in=calls))]

    exporter = RuntimeExporter(source)
    await exporter.refresh()
    await exporter.refresh()
    fams = {f.name: f for f in exporter.collect()}
    assert fams["shardnet_udp_received_datagrams_total"].samples[0].value == 2


async def test_exports_a_live_server() -> None:
    server = Server(EchoHandler(), RuntimeConfig(host=HOST, workers=2))
    await server.start()
    try:
        reg = Registry()
        exporter = RuntimeExporter(server.collect_reports)
        exporter.install(reg)
        await echo_once(server.tcp_port, b"metered")
        await eventually(lambda: server.stats().closed == 1)
        await exporter.refresh()
        text = reg.render()
        received = [
            line
            for line in text.splitlines()
            if line.startswith("shardnet_received_bytes_total{")
        ]
        assert len(received) == 2
        assert sum(int(line.rsplit(" ", 1)[1]) for line in received) == 7
        counts = [
            int(line.rsplit(" ", 1)[1])
            for line in text.splitlines()
            if line.startswith("shardnet_connection_duration_seconds_count{")
        ]
        assert sum(counts) == 1
    finally:
        await server.stop()


def test_connection_durations_are_a_histogram_per_worker() -> None:
    reg = Registry()
    exporter = RuntimeExporter()
    exporter.install(reg)
    # Lifetimes are recorded in microseconds: 2 ms, 2 ms and 30 s.
    exporter.update(
        [
            WorkerReport(Stats(closed=2), LogLinear([2000, 2000])),
            WorkerReport(Stats(closed=1), LogLinear([30_000_000])),
        ]
    )
    text = reg.render()
    assert "# TYPE shardnet_connection_duration_seconds histogram\n" in text
    assert (
        'shardnet_connection_duration_seconds_bucket{worker="0",le="0.01"} 2\n'
    ) in text
    assert (
        'shardnet_connection_duration_seconds_bucket{worker="1",le="10"} 0\n'
    ) in text
    assert (
        'shardnet_connection_duration_seconds_bucket{worker="1",le="60"} 1\n'
    ) in text
    assert 'shardnet_connection_duration_seconds_count{worker="0"} 2\n' in text


def test_supervisor_worker_health() -> None:
    reg = Registry()
    infos = [
        WorkerInfo(0, 1234, 0, given_up=False),
        WorkerInfo(1, None, 6, given_up=True),
    ]
    RuntimeExporter(workers=lambda: infos).install(reg)
    text = reg.render()
    assert "# TYPE shardnet_worker_restarts_total counter\n" in text
    assert 'shardnet_worker_restarts_total{worker="1"} 6\n' in text
    assert 'shardnet_worker_up{worker="0"} 1\n' in text
    assert 'shardnet_worker_up{worker="1"} 0\n' in text


def test_no_worker_families_without_a_supervisor() -> None:
    reg = Registry()
    RuntimeExporter().install(reg)
    assert "worker_up" not in reg.render()
