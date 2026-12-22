# SPDX-License-Identifier: Apache-2.0
"""Minimal protocol clients used to generate load.

Each submodule implements :class:`~shardnet.bench.wire.base.Codec` for one
protocol. They are written for the load generator only: requests are
prebuilt where possible and parsers count replies without materialising
bodies. :func:`make_codec` picks the codec a workload asks for.
"""

from __future__ import annotations

from ..workload import Workload, parse_resp_ops
from .base import Codec
from .echo import EchoCodec
from .http import HttpCodec
from .line import LineCodec
from .resp import RespCodec

__all__ = ["make_codec"]


def make_codec(workload: Workload) -> Codec:
    """The request/reply codec for ``workload.proto`` (stream protocols)."""
    w = workload
    if w.proto == "tcp":
        return EchoCodec(w.size)
    if w.proto == "http":
        return HttpCodec(
            w.host,
            w.port,
            method=w.method,
            path=w.path,
            headers=w.headers,
            body_size=w.size,
        )
    if w.proto == "resp":
        return RespCodec(
            parse_resp_ops(w.resp_ops),
            keyspace=w.keyspace,
            value_size=w.size,
            seed=w.seed,
        )
    if w.proto == "line":
        return LineCodec(w.line, w.size)
    raise ValueError(f"{w.proto} is not a stream protocol")
