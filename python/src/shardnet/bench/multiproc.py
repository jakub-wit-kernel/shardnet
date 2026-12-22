# SPDX-License-Identifier: Apache-2.0
"""Scale a workload across worker processes.

``--processes N`` splits the connections (and the rate) over N worker
processes, each running its own event loop, the way ``snbench`` spreads
connections over threads; one Python event loop saturates a core long
before a fast server does.

The handshake keeps workers aligned. Each worker reports ``ready`` once
its interpreter is up; the parent then sends every worker the same start
time on the monotonic clock, which on Linux is shared by all processes.
Warm-up, measurement window and per-second series slots therefore cover
the same instants in every worker, and merging is a plain sum. Workers
send their histograms and series back as ``to_dict()`` JSON over a pipe.

Workers are forked when the parent is single-threaded, which is fastest.
Forking a multi-threaded process can deadlock in the child, so then the
``forkserver`` method is used instead.
"""

from __future__ import annotations

import json
import multiprocessing
import signal
import sys
import threading
import time
from collections.abc import Sequence
from multiprocessing.connection import Connection
from multiprocessing.context import ForkContext, ForkServerContext, SpawnContext
from typing import Any, Literal

from shardnet.common.log import get_logger, get_worker_tag, set_worker_tag

from .engine import run_workload
from .render import progress_line
from .series import SlotSummary
from .stats import RecorderSnapshot
from .workload import Workload

__all__ = ["WorkerError", "merge_reports", "print_progress", "run_processes"]

log = get_logger("bench")

READY_TIMEOUT = 30.0
START_LEAD_NS = 20_000_000  # time for the start message to reach everyone
REPORT_GRACE = 10.0
MAX_REPORT = 512 << 20


class WorkerError(RuntimeError):
    """A worker process failed, crashed or did not report in time."""


def print_progress(summary: SlotSummary) -> None:
    """Live per-second line on stderr, tagged with the worker."""
    print(progress_line(summary, get_worker_tag()), file=sys.stderr, flush=True)


def _worker_main(
    pipe: Connection, workload: Workload, index: int, progress: bool
) -> None:
    set_worker_tag(f"w{index}")
    try:
        pipe.send_bytes(b'{"ready": true}')
        start = json.loads(pipe.recv_bytes(1024))
        if "start_ns" not in start:
            return
        snap = run_workload(
            workload,
            start_ns=int(start["start_ns"]),
            progress=print_progress if progress else None,
        )
        pipe.send_bytes(json.dumps({"stats": snap.to_dict()}).encode())
    except (EOFError, BrokenPipeError):
        pass  # the parent is gone; nobody to report to
    except Exception as e:  # any failure is reported to the parent
        pipe.send_bytes(json.dumps({"error": f"{type(e).__name__}: {e}"}).encode())
    finally:
        pipe.close()


def merge_reports(reports: Sequence[bytes]) -> RecorderSnapshot:
    """Merge the JSON reports of all workers; any error report raises."""
    merged = RecorderSnapshot()
    for i, raw in enumerate(reports):
        try:
            doc: Any = json.loads(raw)
        except ValueError:
            raise WorkerError(f"worker {i} sent malformed JSON") from None
        if not isinstance(doc, dict):
            raise WorkerError(f"worker {i} sent a malformed report")
        if "error" in doc:
            raise WorkerError(f"worker {i} failed: {doc['error']}")
        try:
            merged.merge(RecorderSnapshot.from_dict(doc.get("stats", {})))
        except ValueError as e:
            raise WorkerError(f"worker {i} sent bad stats: {e}") from None
    return merged


StartMethod = Literal["fork", "forkserver", "spawn"]


def _ignore_first_sigint() -> Any:
    """Swallow one SIGINT in the parent; return the handler to restore."""
    if threading.current_thread() is not threading.main_thread():
        return None
    previous = signal.getsignal(signal.SIGINT)

    def once(signum: int, frame: object) -> None:
        log.info("interrupted: waiting for workers to report")
        signal.signal(signal.SIGINT, signal.default_int_handler)

    signal.signal(signal.SIGINT, once)
    return previous


def _start_method() -> StartMethod:
    return "fork" if threading.active_count() == 1 else "forkserver"


def _context(
    method: StartMethod,
) -> ForkContext | ForkServerContext | SpawnContext:
    if method == "fork":
        return multiprocessing.get_context("fork")
    if method == "forkserver":
        return multiprocessing.get_context("forkserver")
    return multiprocessing.get_context("spawn")


def _recv(pipe: Connection, timeout: float, index: int, what: str) -> bytes:
    try:
        if not pipe.poll(max(timeout, 0)):
            raise WorkerError(f"worker {index} did not {what} in {timeout:.1f}s")
        return pipe.recv_bytes(MAX_REPORT)
    except (EOFError, OSError):
        raise WorkerError(f"worker {index} exited before it could {what}") from None


def run_processes(
    workload: Workload,
    *,
    start_method: StartMethod | None = None,
    progress: bool = False,
) -> RecorderSnapshot:
    """Run ``workload`` across ``workload.processes`` workers and merge.

    With ``progress``, every worker prints a line per second to stderr.
    """
    if workload.processes == 1:
        return run_workload(workload, progress=print_progress if progress else None)
    ctx = _context(start_method or _start_method())
    parts = workload.split()
    procs: list[multiprocessing.process.BaseProcess] = []
    pipes: list[Connection] = []
    previous: Any = None
    try:
        for i, part in enumerate(parts):
            parent_end, child_end = ctx.Pipe(duplex=True)
            pipes.append(parent_end)
            worker = ctx.Process(
                target=_worker_main,
                args=(child_end, part, i, progress),
                name=f"shardnet-bench-w{i}",
                daemon=True,
            )
            worker.start()
            procs.append(worker)
            child_end.close()
        for i, pipe in enumerate(pipes):
            _recv(pipe, READY_TIMEOUT, i, "start")
        # Ctrl-C reaches the workers too (same process group); they stop
        # early and report, so the parent keeps waiting for the reports.
        # A second Ctrl-C restores the default and aborts.
        previous = _ignore_first_sigint()
        start_ns = time.monotonic_ns() + START_LEAD_NS
        message = json.dumps({"start_ns": start_ns}).encode()
        for pipe in pipes:
            pipe.send_bytes(message)
        run_for = workload.warmup + workload.duration + REPORT_GRACE
        deadline = time.monotonic() + run_for
        reports = [
            _recv(pipe, deadline - time.monotonic(), i, "report")
            for i, pipe in enumerate(pipes)
        ]
        log.debug("merging reports of %d workers", len(reports))
        return merge_reports(reports)
    finally:
        if previous is not None:
            signal.signal(signal.SIGINT, previous)
        for pipe in pipes:
            pipe.close()
        for proc in procs:
            proc.join(timeout=5)
            if proc.is_alive():
                proc.kill()
                proc.join()
