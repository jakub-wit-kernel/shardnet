# SPDX-License-Identifier: Apache-2.0
"""Runtime stats as Prometheus metrics, one series per worker.

The figures already live in each worker's
:class:`~shardnet.runtime.stats.WorkerReport`, possibly in another
process, so
:class:`RuntimeExporter` does not mirror them into metric objects on
every change. It keeps the latest per-worker snapshots and turns them
into metric families when the registry is scraped; :meth:`refresh`
fetches fresh snapshots first and is meant as the metrics endpoint's
refresh hook. Connection lifetimes are exported as a histogram,
``connection_duration_seconds``, built from the workers' log-linear
histograms. Under a supervisor, each worker slot's restarts and whether
it is up are exported as well.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from typing import NamedTuple

from .metrics import Histogram, MetricFamily, Registry, Sample
from .stats import WorkerReport
from .supervisor import WorkerInfo

__all__ = ["DURATION_BUCKETS", "STATS_METRICS", "RuntimeExporter", "StatsMetric"]

DURATION_BUCKETS = (0.001, 0.01, 0.1, 1.0, 10.0, 60.0, 300.0, 1800.0, 3600.0)
"""Connection lifetimes, from a millisecond to an hour."""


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

ReportSource = Callable[[], Awaitable[Sequence[WorkerReport]]]
WorkerSource = Callable[[], Sequence[WorkerInfo]]


class RuntimeExporter:
    """Collector for per-worker runtime stats; register with a Registry."""

    def __init__(
        self,
        source: ReportSource | None = None,
        *,
        workers: WorkerSource | None = None,
        namespace: str = "shardnet",
    ) -> None:
        self._source = source
        self._workers = workers
        self._prefix = f"{namespace}_" if namespace else ""
        self._reports: list[WorkerReport] = []

    def install(self, registry: Registry) -> None:
        registry.add_collector(self.collect)

    def update(self, reports: Sequence[WorkerReport]) -> None:
        """Replace the per-worker reports exported at the next scrape."""
        self._reports = list(reports)

    async def refresh(self) -> None:
        """Fetch fresh snapshots from the source, if there is one."""
        if self._source is not None:
            self.update(await self._source())

    def collect(self) -> list[MetricFamily]:
        families = []
        for metric in STATS_METRICS:
            name = self._prefix + metric.name
            samples = [
                Sample(name, (("worker", str(i)),), getattr(r.stats, metric.field))
                for i, r in enumerate(self._reports)
            ]
            families.append(MetricFamily(name, metric.kind, metric.help, samples))
        durations = Histogram(
            self._prefix + "connection_duration_seconds",
            "Time from accept to close of closed TCP connections.",
            ["worker"],
            buckets=DURATION_BUCKETS,
            unit=1e-6,
        )
        for i, report in enumerate(self._reports):
            durations.labels(i).merge(report.lifetimes)
        families.append(durations.collect())
        if self._workers is not None:
            families.extend(self._worker_families(self._workers()))
        return families

    def _worker_families(self, workers: Sequence[WorkerInfo]) -> list[MetricFamily]:
        restarts = self._prefix + "worker_restarts_total"
        up = self._prefix + "worker_up"
        return [
            MetricFamily(
                restarts,
                "counter",
                "Times a crashed worker process was restarted.",
                [Sample(restarts, _worker(w), w.restarts) for w in workers],
            ),
            MetricFamily(
                up,
                "gauge",
                "1 while the worker process is running, else 0.",
                [Sample(up, _worker(w), int(w.pid is not None)) for w in workers],
            ),
        ]


def _worker(info: WorkerInfo) -> tuple[tuple[str, str], ...]:
    return (("worker", str(info.index)),)
