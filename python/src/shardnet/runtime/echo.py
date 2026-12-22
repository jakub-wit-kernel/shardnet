# SPDX-License-Identifier: Apache-2.0
"""The echo service: every byte and every datagram goes straight back.

:class:`EchoHandler` is ``snserver``'s handler pair. It is also the
smallest complete example of the handler API: consume everything, send
it back, and let the runtime handle partial writes, backpressure and
closing.

:class:`EchoConfig` holds the service's settings. :func:`load_config`
layers them like every shardnet service, lowest first: defaults, the
TOML file (top-level keys or an ``[echo]`` table), ``SHARDNET_ECHO_*``
environment variables, then command-line flags.
"""

from __future__ import annotations

import dataclasses
import os
from collections.abc import Mapping
from typing import Any, Literal

from shardnet.common.config import (
    build,
    duration_field,
    env_overrides,
    load_toml,
    merge,
    size_field,
)
from shardnet.common.errors import ConfigError

from .config import MAX_WORKERS, RuntimeConfig, default_workers
from .connection import Connection
from .handler import Handler, PeerAddress
from .supervisor import RestartPolicy
from .udp import DatagramEndpoint

__all__ = ["ENV_PREFIX", "EchoConfig", "EchoHandler", "load_config"]

ENV_PREFIX = "SHARDNET_ECHO"


class EchoHandler(Handler):
    """TCP and UDP echo."""

    def on_data(self, conn: Connection, data: memoryview | bytes) -> int:
        # A failed send raises and closes the connection, which is what
        # snserver's "return -1" does.
        conn.send(data)
        return len(data)

    def on_datagram(
        self, endpoint: DatagramEndpoint, data: bytes, addr: PeerAddress
    ) -> None:
        endpoint.sendto(data, addr)


@dataclasses.dataclass(frozen=True, slots=True)
class EchoConfig:
    """Settings of ``shardnet echo``; defaults match ``snserver``."""

    host: str = "0.0.0.0"
    tcp_port: int = 7000
    """-1 disables TCP; 0 picks a free port."""
    udp_port: int = 7000
    """-1 disables UDP; 0 picks a free port."""
    workers: int = 0
    """Worker count; 0 means one per CPU."""
    in_process: bool = False
    """Run every worker on one event loop instead of forking processes."""
    pin_cpus: bool = False
    """Pin each worker process to its own CPU."""
    max_conns: int = 10000
    """Connections per worker."""
    idle: float = duration_field(0.0)
    max_pending_in: int = size_field(1 << 20)
    max_pending_out: int = size_field(1 << 20)
    read_chunk: int = size_field(64 * 1024)
    udp_max_datagram: int = size_field(2048)
    drain: float = duration_field(5.0)
    """How long a graceful stop waits before forcing connections closed."""
    start_timeout: float = duration_field(10.0)
    """How long a forked worker may take to report ready."""
    max_restarts: int = 5
    """Crashes per worker within ``restart_window`` before giving it up."""
    restart_window: float = duration_field(60.0)
    restart_backoff: float = duration_field(0.1)
    """Delay before the first restart; it doubles with each recent crash."""
    restart_backoff_max: float = duration_field(5.0)
    stats_interval: float = duration_field(0.0)
    """Seconds between stats log lines; 0 logs only at exit."""
    metrics_host: str = "127.0.0.1"
    metrics_port: int = -1
    """Port of the /metrics endpoint; -1 disables it, 0 picks one."""
    log_level: str = "info"
    log_format: Literal["text", "json"] = "text"

    def __post_init__(self) -> None:
        if not 0 <= self.workers <= MAX_WORKERS:
            raise ConfigError("workers", f"must be between 0 and {MAX_WORKERS}")
        if self.drain < 0:
            raise ConfigError("drain", "must be >= 0")
        if self.start_timeout <= 0:
            raise ConfigError("start_timeout", "must be > 0")
        if self.max_restarts < 0:
            raise ConfigError("max_restarts", "must be >= 0")
        if self.restart_window <= 0:
            raise ConfigError("restart_window", "must be > 0")
        if not 0 <= self.restart_backoff <= self.restart_backoff_max:
            raise ConfigError(
                "restart_backoff", "need 0 <= restart_backoff <= restart_backoff_max"
            )
        if self.stats_interval < 0:
            raise ConfigError("stats_interval", "must be >= 0")
        if not -1 <= self.metrics_port <= 65535:
            raise ConfigError("metrics_port", "must be -1 (off) or 0..65535")
        if self.log_level.lower() not in ("error", "warn", "warning", "info", "debug"):
            raise ConfigError("log_level", "use error, warn, info or debug")
        self.runtime_config()

    @property
    def nworkers(self) -> int:
        return self.workers or default_workers()

    def restart_policy(self) -> RestartPolicy:
        """How the supervisor treats crashed workers."""
        return RestartPolicy(
            backoff_initial=self.restart_backoff,
            backoff_max=self.restart_backoff_max,
            max_restarts=self.max_restarts,
            window=self.restart_window,
        )

    def runtime_config(self) -> RuntimeConfig:
        """The engine settings these service settings describe."""
        return RuntimeConfig(
            host=self.host,
            tcp_port=self.tcp_port,
            udp_port=self.udp_port,
            workers=self.nworkers,
            max_conns_per_worker=self.max_conns,
            read_chunk=self.read_chunk,
            max_pending_out=self.max_pending_out,
            max_pending_in=self.max_pending_in,
            udp_max_datagram=self.udp_max_datagram,
            idle_timeout=self.idle,
        )


def load_config(
    path: str | os.PathLike[str] | None = None,
    flags: Mapping[str, Any] | None = None,
    environ: Mapping[str, str] | None = None,
) -> EchoConfig:
    """Defaults, then the TOML file, the environment, and set flags."""
    data: dict[str, Any] = {}
    if path is not None:
        doc = load_toml(path)
        section = doc.pop("echo", {})
        if not isinstance(section, Mapping):
            raise ConfigError("echo", "expected a table")
        data = merge(doc, section)
    data = merge(data, env_overrides(ENV_PREFIX, environ))
    data = merge(data, {k: v for k, v in (flags or {}).items() if v is not None})
    return build(EchoConfig, data)
