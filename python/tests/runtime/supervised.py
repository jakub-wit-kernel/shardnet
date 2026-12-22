# SPDX-License-Identifier: Apache-2.0
"""A supervised echo server for the multi-process tests; run as a script.

Besides echoing, workers obey a few test commands sent as a whole TCP
read: ``pid`` answers with the worker's pid, ``cpus`` with its pid and
the CPUs it may run on (``pid:cpu,cpu``), ``crash`` exits the worker
process with status 3, ``hang`` answers ``hanging`` and then blocks its
loop for good (so it ignores stop requests), and ``blast`` queues 4 MiB of output.

Prints a JSON line with the ports and worker pids once ready, and a JSON
line with the aggregate stats on the way out. SIGHUP recycles the
workers and prints a JSON line with the new pids (or the error). Exits 1
if every worker was given up as crash-looping.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import socket
import sys
import time

from shardnet.common.lifecycle import ShutdownSignal, run_service
from shardnet.common.log import configure_logging
from shardnet.runtime.config import RuntimeConfig
from shardnet.runtime.connection import Connection
from shardnet.runtime.echo import EchoHandler
from shardnet.runtime.stats import aggregate
from shardnet.runtime.supervisor import RestartPolicy, Supervisor, WorkerStartError


class TestHandler(EchoHandler):
    def on_open(self, conn: Connection) -> None:
        sock = conn.get_extra_info("socket")
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)

    def on_data(self, conn: Connection, data: memoryview | bytes) -> int:
        cmd = bytes(data)
        if cmd == b"pid":
            conn.send(str(os.getpid()).encode())
        elif cmd == b"cpus":
            cpus = ",".join(map(str, sorted(os.sched_getaffinity(0))))
            conn.send(f"{os.getpid()}:{cpus}".encode())
        elif cmd == b"crash":
            os._exit(3)
        elif cmd == b"hang":
            # The transport writes straight away when it can, so the reply
            # leaves before the loop stops.
            conn.send(b"hanging")
            time.sleep(3600)
        elif cmd == b"blast":
            conn.send(b"b" * (4 << 20))
        else:
            return super().on_data(conn, data)
        return len(data)


async def main(args: argparse.Namespace) -> int:
    configure_logging(args.log_level, stream=sys.stderr)
    sup = Supervisor(
        TestHandler(),
        RuntimeConfig(host="127.0.0.1", workers=args.workers),
        drain=args.drain,
        restart=RestartPolicy(
            backoff_initial=0.05,
            backoff_max=0.2,
            max_restarts=args.max_restarts,
            window=30.0,
        ),
        kill_grace=args.kill_grace,
        report_interval=0.05,
        pin_cpus=args.pin_cpus,
    )
    stop = ShutdownSignal()
    failed = False

    recycles: set[asyncio.Task[None]] = set()

    async def recycle() -> None:
        try:
            await sup.recycle(args.recycle_drain)
        except (WorkerStartError, RuntimeError) as e:
            print(json.dumps({"error": str(e)}), flush=True)
            return
        print(json.dumps({"pids": [w.pid for w in sup.workers()]}), flush=True)

    def on_hangup() -> None:
        task = asyncio.ensure_future(recycle())
        recycles.add(task)
        task.add_done_callback(recycles.discard)

    async def on_ready() -> None:
        asyncio.get_running_loop().add_signal_handler(signal.SIGHUP, on_hangup)
        pids = [w.pid for w in sup.workers()]
        print(json.dumps({"tcp_port": sup.tcp_port, "pids": pids}), flush=True)

    async def watch_failure() -> None:
        nonlocal failed
        await sup.wait_failed()
        failed = True
        stop.trigger()

    watcher = asyncio.ensure_future(watch_failure())
    try:
        await run_service(sup, drain=args.drain, on_ready=on_ready, shutdown=stop)
    finally:
        watcher.cancel()
    total = aggregate(await sup.collect_stats())
    restarts = sum(w.restarts for w in sup.workers())
    print(json.dumps({"stats": total.to_dict(), "restarts": restarts}), flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--drain", type=float, default=2.0)
    parser.add_argument("--kill-grace", type=float, default=1.0)
    parser.add_argument("--max-restarts", type=int, default=5)
    parser.add_argument("--log-level", default="info")
    parser.add_argument("--pin-cpus", action="store_true")
    parser.add_argument("--recycle-drain", type=float, default=None)
    sys.exit(asyncio.run(main(parser.parse_args())))
