# SPDX-License-Identifier: Apache-2.0
"""Server settings, loadable from TOML, the environment or the CLI.

Field names are Redis's configuration names with dashes turned into
underscores (``maxmemory-policy`` is ``maxmemory_policy``), so a setting
reads the same in a TOML file, in ``SHARDNET_KV_*`` environment
variables and in CONFIG GET/SET. The one exception is ``host``, which
CONFIG calls ``bind`` as Redis does.

CONFIG SET goes through :func:`apply_params`, which converts every value,
builds a new config with :func:`dataclasses.replace` so the usual
validation runs, and only then copies the result into the live object:
a multi-parameter CONFIG SET is all or nothing.
"""

from __future__ import annotations

import dataclasses
import re
import typing
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, get_args, get_origin, get_type_hints

from shardnet.common.config import duration_field, size_field

__all__ = [
    "ConfigSetError",
    "KVConfig",
    "OutputLimit",
    "apply_params",
    "format_param",
    "param_names",
    "parse_memory",
    "parse_output_limits",
    "parse_save_points",
]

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


def parse_save_points(text: str) -> list[tuple[int, int]]:
    """Parse ``save``: pairs of ``<seconds> <changes>``; empty disables."""
    words = text.split()
    if len(words) % 2:
        raise ValueError("save expects pairs of <seconds> <changes>")
    try:
        points = [(int(words[i]), int(words[i + 1])) for i in range(0, len(words), 2)]
    except ValueError:
        raise ValueError("save points must be integers") from None
    if any(secs < 1 or changes < 1 for secs, changes in points):
        raise ValueError("save points must be positive")
    return points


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
    # Most bytes of not yet executed requests buffered for one client.
    client_query_buffer_limit: int = size_field(1024 * 1024 * 1024)
    # Per client class: hard limit, soft limit, seconds over the soft limit.
    client_output_buffer_limit: str = "normal 0 0 0 pubsub 32mb 8mb 60"
    # Where snapshot and append-only files live.
    dir: str = "."
    dbfilename: str = "dump.snkv"
    # "<seconds> <changes> ...": BGSAVE when that many changes are that old.
    save: str = ""
    # Log every write to the append-only file, and fsync it this often.
    appendonly: bool = False
    appendfilename: str = "appendonly.aof"
    appendfsync: Literal["always", "everysec", "no"] = "everysec"
    # Load an AOF whose last command was cut short, dropping that command.
    aof_load_truncated: bool = True
    # Rewrite the AOF once it grew this many percent over its size after
    # the last rewrite, if it is at least the minimum size; 0 disables.
    auto_aof_rewrite_percentage: int = 100
    auto_aof_rewrite_min_size: int = size_field(64 * 1024 * 1024)
    output_limits: dict[str, OutputLimit] = field(
        default_factory=dict, init=False, repr=False
    )
    save_points: list[tuple[int, int]] = field(
        default_factory=list, init=False, repr=False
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
        if self.client_query_buffer_limit < 1024 * 1024:
            raise ValueError("client_query_buffer_limit must be at least 1MiB")
        for name in ("dbfilename", "appendfilename"):
            value = getattr(self, name)
            if not value or "/" in value:
                raise ValueError(f"{name} can't be a path, just a filename")
        if self.auto_aof_rewrite_percentage < 0:
            raise ValueError("auto_aof_rewrite_percentage must be >= 0")
        self.output_limits = parse_output_limits(self.client_output_buffer_limit)
        self.save_points = parse_save_points(self.save)


# Settings that only take effect at startup.
_IMMUTABLE = frozenset({"host", "port", "databases", "dir", "appendfilename"})
_RENAMED = {"host": "bind"}


class ConfigSetError(ValueError):
    """A CONFIG SET argument was rejected; ``name`` is the Redis name."""

    def __init__(self, name: str, reason: str) -> None:
        super().__init__(f"{name}: {reason}")
        self.name = name
        self.reason = reason


def param_names() -> dict[str, str]:
    """Redis-style parameter name -> KVConfig attribute."""
    return {
        _RENAMED.get(f.name, f.name.replace("_", "-")): f.name
        for f in dataclasses.fields(KVConfig)
        if f.init
    }


def format_param(config: KVConfig, attr: str) -> str:
    """A setting rendered the way CONFIG GET reports it."""
    value = getattr(config, attr)
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def _convert(attr: str, text: str) -> Any:
    hint = get_type_hints(KVConfig)[attr]
    meta = {f.name: f.metadata for f in dataclasses.fields(KVConfig)}[attr]
    if hint is bool:
        if text.lower() not in ("yes", "no"):
            raise ValueError("argument must be 'yes' or 'no'")
        return text.lower() == "yes"
    if hint is int:
        if meta.get("shardnet.unit") == "size":
            return parse_memory(text)
        try:
            return int(text)
        except ValueError:
            raise ValueError("argument couldn't be parsed into an integer") from None
    if hint is float:
        try:
            value = float(text)
        except ValueError:
            raise ValueError("argument couldn't be parsed into a number") from None
        if value < 0:
            raise ValueError("argument must be >= 0")
        return value
    if get_origin(hint) is typing.Literal:
        if text.lower() not in get_args(hint):
            raise ValueError(f"argument must be one of {', '.join(get_args(hint))}")
        return text.lower()
    if hint is Path:
        return Path(text)
    return text


def apply_params(config: KVConfig, pairs: list[tuple[str, str]]) -> list[str]:
    """Validate and apply CONFIG SET pairs atomically; returns changed attrs."""
    names = param_names()
    changes: dict[str, Any] = {}
    for name, text in pairs:
        attr = names.get(name.lower())
        if attr is None:
            raise ConfigSetError(name, "unknown option")
        if attr in _IMMUTABLE:
            raise ConfigSetError(name, "can't set immutable config")
        try:
            changes[attr] = _convert(attr, text)
        except ValueError as e:
            raise ConfigSetError(name, str(e)) from None
    try:
        updated = dataclasses.replace(config, **changes)
    except ValueError as e:
        name = next(n for n, a in names.items() if a in changes)
        raise ConfigSetError(name, str(e)) from None
    for f in dataclasses.fields(KVConfig):
        setattr(config, f.name, getattr(updated, f.name))
    return list(changes)
