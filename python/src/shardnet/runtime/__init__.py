# SPDX-License-Identifier: Apache-2.0
"""Sharded asyncio server runtime: the pure-Python twin of the C engine.

A *worker* runs one asyncio loop with its own ``SO_REUSEPORT`` TCP and UDP
sockets and owns every connection it accepts, exactly like a C worker
thread owns its epoll set. Handlers see the same callback API
(``on_open``, ``on_data``, ``on_close``, ``on_datagram``) and the same
limits, flow control and counters as ``sn_server``.

Two ways to run workers:

- :class:`Server` runs them all on the current event loop, for
  embedding and tests;
- :class:`Supervisor` forks one process per worker, restarts crashed
  ones and gathers their stats over a control channel.

A minimal server::

    class Upper(Handler):
        def on_data(self, conn, data):
            conn.send(bytes(data).upper())
            return len(data)

    await run_service(Server(Upper(), RuntimeConfig(tcp_port=7000)))
"""

from __future__ import annotations

from .config import RuntimeConfig
from .connection import Connection, ConnectionClosedError, State
from .echo import EchoConfig, EchoHandler
from .exporter import RuntimeExporter
from .handler import Handler, HandlerSpec, PeerAddress
from .metrics import Counter, Gauge, Histogram, Registry
from .metrics_http import MetricsServer
from .server import Server
from .service import Runtime, RuntimeService
from .stats import Stats, WorkerReport, aggregate
from .supervisor import RestartPolicy, Supervisor, WorkerInfo, WorkerStartError
from .udp import DatagramEndpoint
from .worker import Worker

__all__ = [
    "Connection",
    "ConnectionClosedError",
    "Counter",
    "DatagramEndpoint",
    "EchoConfig",
    "EchoHandler",
    "Gauge",
    "Handler",
    "HandlerSpec",
    "Histogram",
    "MetricsServer",
    "PeerAddress",
    "Registry",
    "RestartPolicy",
    "Runtime",
    "RuntimeConfig",
    "RuntimeExporter",
    "RuntimeService",
    "Server",
    "State",
    "Stats",
    "Supervisor",
    "Worker",
    "WorkerInfo",
    "WorkerReport",
    "WorkerStartError",
    "aggregate",
]
