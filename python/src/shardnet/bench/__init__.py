# SPDX-License-Identifier: Apache-2.0
"""Load generator and benchmark reporting for shardnet services.

``shardnet bench`` drives a server over TCP echo, UDP echo, HTTP/1.1, RESP
or a line protocol, in a closed loop (connections x pipeline depth) or an
open loop at a fixed arrival rate. Latency goes into the same log-linear
histogram the C ``snbench`` uses, so the ``RESULT`` lines of both tools
can be compared directly.

The package depends only on :mod:`shardnet.common`; the protocol clients
it needs are deliberately minimal and live here, so a benchmark never
shares code (and therefore bugs) with the server it measures.
"""

from __future__ import annotations
