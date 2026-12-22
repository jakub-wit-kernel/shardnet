# SPDX-License-Identifier: Apache-2.0
"""Runtime stats as Prometheus metrics, one series per worker.

The figures already live in each worker's
:class:`~shardnet.runtime.stats.Stats`, possibly in another process, so
:class:`RuntimeExporter` does not mirror them into metric objects on
every change. It keeps the latest per-worker snapshots and turns them
into metric families when the registry is scraped; :meth:`refresh`
fetches fresh snapshots first and is meant as the metrics endpoint's
refresh hook.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from typing import NamedTuple

from .metrics import MetricFamily, Registry, Sample
from .stats import Stats

__all__ = ["STATS_METRICS", "RuntimeExporter", "StatsMetric"]


class StatsMetric(NamedTuple):
    field: str
    name: str
    kind: str
    help: str


STATS_METRICS = (
    StatsMetric("accepted", "connections_accepted_total", "counter",
                "TCP connections accepted."),
    StatsMetric("rejected", "connections_rejected_total", "counter",
                "TCP connections closed at accept: worker full or draining."),
    StatsMetric("closed", "connections_closed_total", "counter",
                "TCP connections closed for any reason."),
    StatsMetric("active", "connections_active", "gauge",
                "TCP connections open now."),
    StatsMetric("timeouts", "connections_timed_out_total", "counter",
                "TCP connections closed by the idle timeout."),
    StatsMetric("bytes_in", "received_bytes_total", "counter",
                "Bytes read from TCP connections."),
    StatsMetric("bytes_out", "sent_bytes_total", "counter",
                "Bytes written to TCP connections."),
    StatsMetric("read_pauses", "read_pauses_total", "counter",
                "Times backpressure paused reading from a connection."),
    StatsMetric("pending_out", "pending_output_bytes", "gauge",
                "Bytes queued for sending now."),
    StatsMetric("udp_in", "udp_received_datagrams_total", "counter",
                "UDP datagrams received and handled."),
    StatsMetric("udp_out", "udp_sent_datagrams_total", "counter",
                "UDP datagrams sent."),
    StatsMetric("udp_dropped", "udp_dropped_datagrams_total", "counter",
                "UDP datagrams dropped: oversized, failed or shed sends."),
)  # fmt: skip
"""How each :class:`Stats` field is exported, in ``sn_stats`` order."""

StatsSource = Callable[[], Awaitable[Sequence[Stats]]]


class RuntimeExporter:
    """Collector for per-worker runtime stats; register with a Registry."""

    def __init__(
        self, source: StatsSource | None = None, *, namespace: str = "shardnet"
    ) -> None:
        self._source = source
        self._prefix = f"{namespace}_" if namespace else ""
        self._per_worker: list[Stats] = []

    def install(self, registry: Registry) -> None:
        registry.add_collector(self.collect)

    def update(self, per_worker: Sequence[Stats]) -> None:
        """Replace the snapshots exported at the next scrape."""
        self._per_worker = list(per_worker)

    async def refresh(self) -> None:
        """Fetch fresh snapshots from the source, if there is one."""
        if self._source is not None:
            self.update(await self._source())

    def collect(self) -> list[MetricFamily]:
        families = []
        for metric in STATS_METRICS:
            name = self._prefix + metric.name
            samples = [
                Sample(name, (("worker", str(i)),), getattr(stats, metric.field))
                for i, stats in enumerate(self._per_worker)
            ]
            families.append(MetricFamily(name, metric.kind, metric.help, samples))
        return families
