# SPDX-License-Identifier: Apache-2.0
"""Engine settings, with the defaults and bounds of the C ``sn_config``.

:class:`RuntimeConfig` is validated on construction with the same rules
``sn_server_create()`` applies, so a setting the C engine would reject
with ``-EINVAL`` raises :class:`~shardnet.common.errors.ConfigError` here,
naming the offending key. Sizes and durations accept ``"64KiB"`` and
``"30s"`` through :func:`shardnet.common.config.build`.
"""

from __future__ import annotations

import dataclasses
import os

from shardnet.common.config import duration_field, size_field
from shardnet.common.errors import ConfigError

__all__ = [
    "MAX_DATAGRAM",
    "MAX_READ_CHUNK",
    "MAX_WORKERS",
    "RuntimeConfig",
    "default_workers",
]

MAX_WORKERS = 1024
# A datagram cannot carry more than 64 KiB.
MAX_DATAGRAM = 65536
MAX_READ_CHUNK = 64 << 20


def default_workers() -> int:
    """One worker per CPU this process may run on, like ``sn_config_init``."""
    try:
        return max(1, len(os.sched_getaffinity(0)))
    except (AttributeError, OSError):  # pragma: no cover - non-Linux
        return max(1, os.cpu_count() or 1)


@dataclasses.dataclass(frozen=True, slots=True)
class RuntimeConfig:
    """How a worker binds, admits, buffers and times out connections."""

    host: str = "0.0.0.0"
    tcp_port: int = 0
    """-1 disables TCP; 0 picks a free port shared by every worker."""
    udp_port: int = -1
    """-1 disables UDP; 0 picks a free port shared by every worker."""
    workers: int = 1
    max_conns_per_worker: int = 10000
    read_chunk: int = size_field(64 * 1024)
    """Bytes per read: the size of each worker's shared read buffer."""
    max_pending_out: int = size_field(1 << 20)
    """Queued output that pauses reading (backpressure); resumes at half."""
    max_pending_in: int = size_field(1 << 20)
    """Unconsumed input that closes the connection."""
    udp_max_datagram: int = size_field(2048)
    """Larger datagrams are dropped and counted."""
    idle_timeout: float = duration_field(0.0)
    """Seconds without reads or sends before a connection is closed; 0 = off."""
    backlog: int = 1024

    def __post_init__(self) -> None:
        if not 1 <= self.workers <= MAX_WORKERS:
            raise ConfigError("workers", f"must be between 1 and {MAX_WORKERS}")
        for key in ("tcp_port", "udp_port"):
            if not -1 <= getattr(self, key) <= 65535:
                raise ConfigError(key, "must be -1 (off) or between 0 and 65535")
        if self.tcp_port < 0 and self.udp_port < 0:
            raise ConfigError("tcp_port", "TCP and UDP cannot both be disabled")
        if self.max_conns_per_worker < 1:
            raise ConfigError("max_conns_per_worker", "must be at least 1")
        if not 1 <= self.read_chunk <= MAX_READ_CHUNK:
            raise ConfigError("read_chunk", f"must be between 1 and {MAX_READ_CHUNK}")
        if self.max_pending_out < 1:
            raise ConfigError("max_pending_out", "must be at least 1")
        if self.max_pending_in < 1:
            raise ConfigError("max_pending_in", "must be at least 1")
        if self.udp_port >= 0 and not 1 <= self.udp_max_datagram <= MAX_DATAGRAM:
            raise ConfigError(
                "udp_max_datagram", f"must be between 1 and {MAX_DATAGRAM}"
            )
        if self.idle_timeout < 0:
            raise ConfigError("idle_timeout", "must be >= 0")
        if self.backlog < 1:
            raise ConfigError("backlog", "must be at least 1")

    @property
    def tcp_enabled(self) -> bool:
        return self.tcp_port >= 0

    @property
    def udp_enabled(self) -> bool:
        return self.udp_port >= 0

    def replace(self, **changes: object) -> RuntimeConfig:
        """A validated copy with ``changes`` applied."""
        return dataclasses.replace(self, **changes)  # type: ignore[arg-type]
