# SPDX-License-Identifier: Apache-2.0
"""Server settings, loadable from TOML, the environment or the CLI.

Field names are Redis's configuration names with dashes turned into
underscores (``maxmemory-policy`` is ``maxmemory_policy``), so a setting
reads the same in a TOML file, in ``SHARDNET_KV_*`` environment
variables and in CONFIG GET/SET.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Literal

from shardnet.common.config import duration_field, size_field

__all__ = ["KVConfig", "OutputLimit", "parse_memory", "parse_output_limits"]

_MEMORY_RE = re.compile(r"(\d+)([kmg]b?)?", re.IGNORECASE)
_MEMORY_UNITS = {
    "": 1,
    "k": 1000,
    "kb": 1024,
    "m": 1000**2,
    "mb": 1024**2,
    "g": 1000**3,
    "gb": 1024**3,
}


def parse_memory(text: str) -> int:
    """A byte count in Redis's notation, where ``1k`` is 1000 and ``1kb`` 1024.

    CONFIG SET uses this so ``maxmemory 100mb`` means what it means to
    Redis; config files and flags use the common size syntax instead.
    """
    m = _MEMORY_RE.fullmatch(text.strip())
    if m is None:
        raise ValueError(f"invalid memory amount {text!r}")
    return int(m.group(1)) * _MEMORY_UNITS[(m.group(2) or "").lower()]


@dataclass(frozen=True, slots=True)
class OutputLimit:
    """Disconnect a client whose pending output exceeds ``hard`` bytes, or
    exceeds ``soft`` bytes for longer than ``soft_seconds``. 0 disables."""

    hard: int = 0
    soft: int = 0
    soft_seconds: int = 0


def parse_output_limits(text: str) -> dict[str, OutputLimit]:
    """Parse ``client-output-buffer-limit``: ``<class> <hard> <soft> <secs>``...

    Classes are ``normal`` and ``pubsub``; ``replica`` is accepted for
    compatibility and ignored, as there is no replication.
    """
    words = text.split()
    if not words or len(words) % 4:
        raise ValueError("expected groups of <class> <hard> <soft> <seconds>")
    limits: dict[str, OutputLimit] = {}
    for i in range(0, len(words), 4):
        kind = words[i].lower()
        if kind == "slave":
            kind = "replica"
        if kind not in ("normal", "pubsub", "replica"):
            raise ValueError(f"unknown client class {words[i]!r}")
        seconds = int(words[i + 3])
        if seconds < 0:
            raise ValueError("soft limit seconds must be >= 0")
        limits[kind] = OutputLimit(
            parse_memory(words[i + 1]), parse_memory(words[i + 2]), seconds
        )
    return limits


@dataclass(slots=True)
class KVConfig:
    """All kv server settings. Mutable: CONFIG SET changes it at run time."""

    host: str = "127.0.0.1"
    port: int = 6379
    databases: int = 16
    requirepass: str = ""
    # Server cron frequency: active expiry, client timeouts, rehashing.
    hz: int = 10
    maxclients: int = 10000
    # 1-10: how hard active expiry works to reclaim expired keys.
    active_expire_effort: int = 1
    # Evict (or refuse writes) once the dataset estimate passes this; 0 = off.
    maxmemory: int = size_field(0)
    maxmemory_policy: Literal[
        "noeviction",
        "allkeys-lru",
        "volatile-lru",
        "allkeys-random",
        "volatile-random",
        "volatile-ttl",
    ] = "noeviction"
    # Keys sampled per database per eviction: more is closer to true LRU.
    maxmemory_samples: int = 5
    # Close clients idle for this long; 0 disables.
    timeout: float = duration_field(0.0)
    # Largest bulk string a client may send.
    proto_max_bulk_len: int = size_field(512 * 1024 * 1024)
    # Per client class: hard limit, soft limit, seconds over the soft limit.
    client_output_buffer_limit: str = "normal 0 0 0 pubsub 32mb 8mb 60"
    output_limits: dict[str, OutputLimit] = field(
        default_factory=dict, init=False, repr=False
    )

    def __post_init__(self) -> None:
        if not 1 <= self.databases <= 1024:
            raise ValueError("databases must be between 1 and 1024")
        if not 0 <= self.port <= 65535:
            raise ValueError("port must be between 0 and 65535")
        if not 1 <= self.hz <= 500:
            raise ValueError("hz must be between 1 and 500")
        if not 1 <= self.active_expire_effort <= 10:
            raise ValueError("active_expire_effort must be between 1 and 10")
        if not 1 <= self.maxmemory_samples <= 64:
            raise ValueError("maxmemory_samples must be between 1 and 64")
        if self.maxclients < 1:
            raise ValueError("maxclients must be at least 1")
        if self.proto_max_bulk_len < 1024 * 1024:
            raise ValueError("proto_max_bulk_len must be at least 1MiB")
        self.output_limits = parse_output_limits(self.client_output_buffer_limit)
