# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import json
import multiprocessing
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from shardnet.bench.multiproc import WorkerError, merge_reports, run_processes
from shardnet.bench.stats import ErrorKind, Recorder
from shardnet.bench.workload import Workload

ECHO_SERVER = Path(__file__).with_name("echo_server.py")
S = 1_000_000_000


@pytest.fixture
def echo_ports() -> Iterator[tuple[int, int]]:
    """A real echo server process: (tcp_port, udp_port)."""
    proc = subprocess.Popen(  # noqa: S603 - our own script
        [sys.executable, str(ECHO_SERVER)],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        line = proc.stdout.readline().split()
        assert line[0] == "listening", line
        ports = dict(p.split("=") for p in line[1:])
        yield int(ports["tcp"]), int(ports["udp"])
    finally:
        proc.terminate()
        proc.communicate(timeout=10)


def report(latencies: list[int], second: int = 0, **errors: int) -> bytes:
    rec = Recorder(lambda: 0)
    rec.start_measuring(0)
    for v in latencies:
        rec.record(v, second * S)
    rec.record_bytes(len(latencies) * 10, second * S)
    for kind, n in errors.items():
        for _ in range(n):
            rec.record_error(ErrorKind(kind), second * S)
    rec.finish(2 * S)
    return json.dumps({"stats": rec.snapshot().to_dict()}).encode()


def test_merge_reports_sums_workers_exactly() -> None:
    merged = merge_reports(
        [report([1_000, 2_000], timeout=1), report([30_000] * 3, second=1, closed=2)]
    )
    assert merged.requests == 5
    assert merged.bytes == 50
    assert merged.errors["timeout"] == 1
    assert merged.errors["closed"] == 2
    assert merged.hist.total == 5
    assert merged.hist.min == 1_000
    assert merged.hist.max == 30_000
    assert [s.requests for s in merged.series] == [2, 3]
    assert merged.series[1].errors == 2
    assert merged.elapsed_s == 2.0


def test_merged_percentiles_equal_a_single_histogram() -> None:
    a = list(range(1_000, 100_000, 997))
    b = list(range(50_000, 900_000, 3_001))
    merged = merge_reports([report(a), report(b)])
    single = json.loads(report(a + b))["stats"]
    assert merged.hist.to_dict() == single["hist"]


@pytest.mark.parametrize(
    ("raw", "match"),
    [
        (b"not json", "malformed JSON"),
        (b"[1, 2]", "malformed report"),
        (b'{"error": "ValueError: boom"}', "boom"),
        (b'{"stats": {"hist": {"total": 3}}}', "bad stats"),
    ],
)
def test_merge_reports_rejects_bad_reports(raw: bytes, match: str) -> None:
    with pytest.raises(WorkerError, match=match):
        merge_reports([report([1]), raw])


def test_single_process_runs_inline(echo_ports: tuple[int, int]) -> None:
    w = Workload(port=echo_ports[0], conns=2, duration=0.1, warmup=0)
    snap = run_processes(w)
    assert snap.requests > 0


@pytest.mark.parametrize("method", ["fork", "forkserver"])
def test_workers_run_in_separate_processes(
    echo_ports: tuple[int, int], method: str
) -> None:
    w = Workload(
        port=echo_ports[0], conns=3, depth=2, processes=2, duration=0.3, warmup=0.05
    )
    started = time.monotonic()
    snap = run_processes(w, start_method=method)
    assert time.monotonic() - started < 10
    assert snap.requests > 0
    assert snap.error_total == 0
    assert snap.hist.total == snap.requests
    assert sum(s.requests for s in snap.series) == snap.requests
    assert 0.25 < snap.elapsed_s < 1.0


def test_udp_across_processes(echo_ports: tuple[int, int]) -> None:
    w = Workload(
        proto="udp", port=echo_ports[1], conns=2, processes=2, duration=0.2, warmup=0
    )
    snap = run_processes(w)
    assert snap.requests > 0


def test_worker_failure_is_reported() -> None:
    # The HTTP codec refuses a user Content-Length only when it is built,
    # inside the worker; the workload itself validated fine.
    w = Workload(proto="http", headers=("Content-Length: 1",), processes=2, conns=2)
    with pytest.raises(WorkerError, match="worker 0 failed: ValueError"):
        run_processes(w, start_method="fork")


def test_no_worker_outlives_the_run(echo_ports: tuple[int, int]) -> None:
    w = Workload(port=echo_ports[0], conns=2, processes=2, duration=0.05, warmup=0)
    run_processes(w, start_method="fork")
    assert multiprocessing.active_children() == []
