# SPDX-License-Identifier: Apache-2.0
"""``shardnet echo``: the TCP and UDP echo server, like the C ``snserver``.

Prints ``listening tcp=<port> udp=<port> workers=<n>`` once every worker
is serving (``-1`` for a disabled protocol), logs a stats line every
``--stats-interval`` and once more at exit, and drains gracefully on
SIGINT or SIGTERM. By default each worker is a forked process; with
``--in-process`` all workers share one event loop.

Every option can also come from a TOML file (``--config``) or from a
``SHARDNET_ECHO_<OPTION>`` environment variable; flags win over the
environment, which wins over the file.

Exit status: 0 after a clean stop, 1 if the server could not start or
every worker crash-looped, 2 for bad options.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Sequence

from shardnet.common.errors import ConfigError
from shardnet.common.lifecycle import ShutdownSignal, run_service
from shardnet.common.log import configure_logging, get_logger

from .echo import ENV_PREFIX, EchoConfig, EchoHandler, load_config
from .server import Server
from .service import Runtime, RuntimeService
from .supervisor import Supervisor, WorkerStartError

__all__ = ["build_parser", "main", "serve"]

log = get_logger("echo")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="shardnet echo",
        description="Sharded TCP and UDP echo server on the asyncio runtime.",
        epilog=f"Options can also be set as {ENV_PREFIX}_<OPTION> environment "
        "variables or in a TOML file. Sizes accept units (64KiB, 1MiB) and "
        "durations accept 250ms, 30s, 1m.",
    )
    add = parser.add_argument
    add("--config", metavar="FILE", help="TOML file with settings")
    add("--host", help="bind address (default 0.0.0.0)")
    add("--tcp-port", metavar="N", help="TCP port, 0 = any, -1 = off (7000)")
    add("--udp-port", metavar="N", help="UDP port, 0 = any, -1 = off (7000)")
    add("--workers", metavar="N", help="worker count, 0 = one per CPU (0)")
    add(
        "--in-process",
        action="store_const",
        const=True,
        help="run all workers on one event loop instead of forking",
    )
    add(
        "--pin-cpus",
        action="store_const",
        const=True,
        help="pin each worker process to its own CPU",
    )
    add("--max-conns", metavar="N", help="connections per worker (10000)")
    add("--idle", metavar="DURATION", help="idle timeout, 0 = off (0)")
    add("--max-pending-in", metavar="SIZE", help="unconsumed input limit (1MiB)")
    add("--max-pending-out", metavar="SIZE", help="backpressure threshold (1MiB)")
    add("--read-chunk", metavar="SIZE", help="bytes per read (64KiB)")
    add("--udp-max-datagram", metavar="SIZE", help="largest datagram (2048)")
    add("--drain", metavar="DURATION", help="graceful stop deadline (5s)")
    add("--stats-interval", metavar="DURATION", help="stats log period, 0 = off")
    add("--metrics-host", metavar="ADDR", help="metrics address (127.0.0.1)")
    add("--metrics-port", metavar="N", help="serve /metrics, 0 = any, -1 = off")
    add("--log-level", metavar="LEVEL", help="error, warn, info or debug (info)")
    add("--log-format", metavar="FORMAT", help="text or json (text)")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    flags = {k: v for k, v in vars(args).items() if k != "config"}
    try:
        config = load_config(args.config, flags)
    except ConfigError as e:
        print(f"shardnet echo: {e}", file=sys.stderr)
        return 2
    configure_logging(config.log_level, config.log_format)
    return asyncio.run(serve(config))


def make_runtime(config: EchoConfig) -> Runtime:
    """The runtime mode ``config`` asks for, serving the echo handler."""
    runtime_config = config.runtime_config()
    if config.in_process:
        return Server(EchoHandler(), runtime_config)
    return Supervisor(
        EchoHandler(), runtime_config, drain=config.drain, pin_cpus=config.pin_cpus
    )


async def serve(config: EchoConfig) -> int:
    """Run the echo service until a signal; returns the exit status."""
    service = RuntimeService(
        make_runtime(config),
        stats_interval=config.stats_interval,
        metrics_host=config.metrics_host,
        metrics_port=None if config.metrics_port < 0 else config.metrics_port,
    )
    shutdown = ShutdownSignal()
    failed = False
    watcher: asyncio.Future[None] | None = None

    async def watch_workers(supervisor: Supervisor) -> None:
        nonlocal failed
        await supervisor.wait_failed()
        log.error("every worker is crash-looping; shutting down")
        failed = True
        shutdown.trigger()

    def on_ready() -> None:
        nonlocal watcher
        print(
            f"listening tcp={service.tcp_port} udp={service.udp_port} "
            f"workers={service.nworkers}",
            flush=True,
        )
        if isinstance(service.runtime, Supervisor):
            watcher = asyncio.ensure_future(watch_workers(service.runtime))

    error = None
    try:
        await run_service(
            service, drain=config.drain, on_ready=on_ready, shutdown=shutdown
        )
    except (OSError, WorkerStartError) as e:
        error = str(e)
    finally:
        if watcher is not None:
            watcher.cancel()
    if error is not None:
        # The only failures that escape run_service happen while starting.
        log.error("cannot create server: %s", error)
        return 1
    return 1 if failed else 0
