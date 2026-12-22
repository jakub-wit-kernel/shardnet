# SPDX-License-Identifier: Apache-2.0
"""Sharded asyncio server runtime: the pure-Python twin of the C engine.

A *worker* runs one asyncio loop with its own ``SO_REUSEPORT`` TCP and UDP
sockets and owns every connection it accepts, exactly like a C worker
thread owns its epoll set. Handlers see the same callback API
(``on_open``, ``on_data``, ``on_close``, ``on_datagram``) and the same
limits, flow control and counters as ``sn_server``.
"""

from __future__ import annotations

from .stats import Stats

__all__ = ["Stats"]
