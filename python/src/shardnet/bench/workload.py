# SPDX-License-Identifier: Apache-2.0
"""What to run: the validated description of one benchmark.

A :class:`Workload` is a frozen dataclass, so the CLI, a TOML scenario
row (through :func:`shardnet.common.config.build`) and a worker process
(through pickling) all see the same validated object. Defaults and
limits follow ``snbench``: 32 connections, 64-byte messages, depth 1,
5 s measured after a 1 s warm-up, and a pipeline depth of at most 255.

``rate`` selects the load model. Zero means a closed loop where every
connection keeps ``depth`` requests in flight; a positive rate means an
open loop issuing that many requests per second in total, whatever the
server does.
"""

from __future__ import annotations

import dataclasses
import re
from dataclasses import dataclass
from typing import Literal

from shardnet.common.config import duration_field, size_field
from shardnet.common.errors import ConfigError

__all__ = [
    "HTTP_METHODS",
    "MAX_DEPTH",
    "PROTOCOLS",
    "RESP_OPS",
    "Workload",
    "parse_resp_ops",
]

Proto = Literal["tcp", "udp", "http", "resp", "line"]
PROTOCOLS: tuple[str, ...] = ("tcp", "udp", "http", "resp", "line")
HTTP_METHODS = ("GET", "HEAD", "POST", "PUT", "DELETE")
RESP_OPS = ("ping", "get", "set")

MAX_DEPTH = 255
MAX_CONNS = 1_000_000
MAX_PROCESSES = 256
MAX_SIZE = 64 << 20
MAX_UDP_SIZE = 65_000
MIN_SIZE = 8  # the UDP tag and snbench's minimum

_HEADER_NAME = re.compile(r"^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")


def parse_resp_ops(spec: str) -> dict[str, int]:
    """Parse a RESP command mix such as ``"get=9,set=1"`` or ``"ping"``."""
    mix: dict[str, int] = {}
    for raw in spec.split(","):
        part = raw.strip().lower()
        if not part:
            continue
        name, _, weight_text = part.partition("=")
        name = name.strip()
        if name not in RESP_OPS:
            raise ValueError(f"unknown RESP command {name!r} (valid: ping, get, set)")
        try:
            weight = int(weight_text) if weight_text else 1
        except ValueError:
            raise ValueError(f"bad weight in {part!r}") from None
        if weight < 0:
            raise ValueError(f"negative weight in {part!r}")
        mix[name] = mix.get(name, 0) + weight
    if not mix or not any(mix.values()):
        raise ValueError("RESP command mix is empty")
    return mix


def _check_range(key: str, value: float, lo: float, hi: float) -> None:
    if not lo <= value <= hi:
        raise ConfigError(key, f"must be between {lo:g} and {hi:g}, got {value:g}")


@dataclass(frozen=True)
class Workload:
    """One benchmark: protocol, target, concurrency and load model."""

    proto: Proto = "tcp"
    host: str = "127.0.0.1"
    port: int = 7000
    conns: int = 32
    depth: int = 1
    size: int = size_field(64)
    duration: float = duration_field(5.0)
    warmup: float = duration_field(1.0)
    rate: float = 0.0
    processes: int = 1
    ramp: float = duration_field(0.0)
    timeout: float = duration_field(5.0)
    connect_timeout: float = duration_field(2.0)
    udp_loss: float = duration_field(0.2)
    method: str = "GET"
    path: str = "/"
    headers: tuple[str, ...] = ()
    resp_ops: str = "ping"
    keyspace: int = 1000
    line: str = ""
    seed: int = 0

    def __post_init__(self) -> None:
        if self.proto not in PROTOCOLS:
            raise ConfigError("proto", f"must be one of {', '.join(PROTOCOLS)}")
        if not self.host:
            raise ConfigError("host", "must not be empty")
        _check_range("port", self.port, 1, 65535)
        _check_range("conns", self.conns, 1, MAX_CONNS)
        _check_range("depth", self.depth, 1, MAX_DEPTH)
        _check_range("size", self.size, MIN_SIZE, MAX_SIZE)
        _check_range("processes", self.processes, 1, MAX_PROCESSES)
        if self.conns < self.processes:
            raise ConfigError("conns", "must be at least the number of processes")
        _check_range("duration", self.duration, 0.05, 86_400)
        _check_range("warmup", self.warmup, 0, 3_600)
        _check_range("ramp", self.ramp, 0, 3_600)
        _check_range("rate", self.rate, 0, 1e8)
        _check_range("timeout", self.timeout, 0.001, 3_600)
        _check_range("connect_timeout", self.connect_timeout, 0.001, 3_600)
        _check_range("udp_loss", self.udp_loss, 0.001, 60)
        _check_range("keyspace", self.keyspace, 1, 1 << 40)
        if self.proto == "udp" and self.size > MAX_UDP_SIZE:
            raise ConfigError("size", f"UDP messages are at most {MAX_UDP_SIZE} bytes")
        if self.method.upper() not in HTTP_METHODS:
            raise ConfigError("method", f"must be one of {', '.join(HTTP_METHODS)}")
        if not self.path.startswith("/") or any(c in self.path for c in " \r\n"):
            raise ConfigError("path", "must start with '/' and contain no spaces")
        for i, header in enumerate(self.headers):
            name, sep, value = header.partition(":")
            if not sep or not _HEADER_NAME.match(name.strip()):
                raise ConfigError(f"headers[{i}]", "expected 'Name: value'")
            if "\r" in value or "\n" in value:
                raise ConfigError(f"headers[{i}]", "must not contain line breaks")
        try:
            parse_resp_ops(self.resp_ops)
        except ValueError as e:
            raise ConfigError("resp_ops", str(e)) from None
        if "\n" in self.line or "\r" in self.line:
            raise ConfigError("line", "must be a single line")

    @property
    def closed_loop(self) -> bool:
        return self.rate == 0

    @property
    def effective_depth(self) -> int:
        """UDP keeps one datagram in flight per socket, as snbench does."""
        return 1 if self.proto == "udp" else self.depth

    def split(self) -> list[Workload]:
        """Per-process workloads: connections and rate shared out evenly.

        Process ``i`` gets one extra connection while ``i`` is below the
        remainder, exactly like snbench spreads connections over threads.
        """
        n = self.processes
        parts = []
        for i in range(n):
            conns = self.conns // n + (1 if i < self.conns % n else 0)
            rate = self.rate * conns / self.conns
            parts.append(
                dataclasses.replace(
                    self, conns=conns, rate=rate, processes=1, seed=self.seed + i
                )
            )
        return parts

    def label(self) -> str:
        """Short human description, e.g. ``tcp conns=64 size=64 depth=16``."""
        text = f"{self.proto} conns={self.conns} size={self.size} depth={self.depth}"
        if not self.closed_loop:
            text += f" rate={self.rate:g}"
        return text
