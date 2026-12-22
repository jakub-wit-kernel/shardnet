# SPDX-License-Identifier: Apache-2.0
"""Typed settings for topics, consumer groups and the broker.

:class:`TopicConfig` holds the per-topic storage settings. The broker's
``[topic_defaults]`` table provides the defaults, and a topic can
override any of them at creation time with ``key=value`` strings, which
go through the same :func:`shardnet.common.config.build` conversion as
the config file, so ``"64MiB"`` or ``"7d"`` work everywhere.
"""

from __future__ import annotations

import enum
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from shardnet.common.config import build, duration_field, merge, size_field, to_dict

from .codec import DEFAULT_MAX_FRAME_BYTES

__all__ = [
    "FRAME_HEADROOM",
    "BrokerConfig",
    "FsyncPolicy",
    "GroupConfig",
    "TopicConfig",
]

_DAY = 86400.0

#: Bytes of a frame kept free of record data, for the response fields
#: around it; a topic's ``max_batch_bytes`` must leave this much room.
FRAME_HEADROOM = 1024


class FsyncPolicy(enum.Enum):
    """When appended data is forced to stable storage."""

    ALWAYS = "always"
    INTERVAL = "interval"
    NEVER = "never"


@dataclass(frozen=True)
class TopicConfig:
    """Storage settings of one topic (all partitions share them)."""

    segment_bytes: int = size_field(64 * 1024 * 1024)
    segment_age: float | None = duration_field(7 * _DAY)
    retention_bytes: int | None = size_field(None)  # type: ignore[arg-type]
    retention_age: float | None = duration_field(7 * _DAY)
    index_interval_bytes: int = size_field(4096)
    max_batch_bytes: int = size_field(1024 * 1024)
    fsync: FsyncPolicy = FsyncPolicy.INTERVAL
    fsync_interval: float = duration_field(1.0)

    def __post_init__(self) -> None:
        if self.segment_bytes < 1024:
            raise ValueError("segment_bytes must be at least 1KiB")
        if self.max_batch_bytes > self.segment_bytes:
            raise ValueError("max_batch_bytes must not exceed segment_bytes")
        if self.max_batch_bytes < 64:
            raise ValueError("max_batch_bytes must be at least 64 bytes")
        if self.index_interval_bytes <= 0:
            raise ValueError("index_interval_bytes must be positive")
        if self.segment_age is not None and self.segment_age <= 0:
            raise ValueError("segment_age must be positive")
        if self.retention_age is not None and self.retention_age <= 0:
            raise ValueError("retention_age must be positive")
        if self.fsync_interval <= 0:
            raise ValueError("fsync_interval must be positive")

    @property
    def segment_ms(self) -> int | None:
        return None if self.segment_age is None else int(self.segment_age * 1000)

    @property
    def retention_ms(self) -> int | None:
        return None if self.retention_age is None else int(self.retention_age * 1000)

    @property
    def fsync_interval_ms(self) -> int:
        return int(self.fsync_interval * 1000)

    def with_overrides(self, overrides: Mapping[str, object]) -> TopicConfig:
        """A copy with ``overrides`` applied (raises ``ConfigError`` if invalid)."""
        return build(TopicConfig, merge(to_dict(self), dict(overrides)))

    def to_strings(self) -> dict[str, str]:
        """Settings as the strings the wire protocol carries."""
        return {k: "none" if v is None else str(v) for k, v in to_dict(self).items()}


@dataclass(frozen=True)
class GroupConfig:
    """Consumer group coordination settings."""

    min_session_timeout: float = duration_field(1.0)
    max_session_timeout: float = duration_field(300.0)
    # Hold the first rebalance of an empty group this long so that members
    # starting together land in one generation instead of several.
    initial_rebalance_delay: float = duration_field(0.0)
    max_size: int = 256
    check_interval: float = duration_field(0.1)
    offsets_fsync: bool = True
    offsets_compact_entries: int = 10_000

    def __post_init__(self) -> None:
        if not 0 < self.min_session_timeout <= self.max_session_timeout:
            raise ValueError("need 0 < min_session_timeout <= max_session_timeout")
        if self.max_size < 1:
            raise ValueError("max_size must be at least 1")
        if self.check_interval <= 0:
            raise ValueError("check_interval must be positive")
        if self.offsets_compact_entries < 1:
            raise ValueError("offsets_compact_entries must be at least 1")


DEFAULT_PORT = 7092


@dataclass(frozen=True)
class BrokerConfig:
    """Everything ``shardnet mq serve`` can be configured with.

    In TOML the nested settings are the ``[topic_defaults]`` and
    ``[groups]`` tables.
    """

    host: str = "127.0.0.1"
    port: int = DEFAULT_PORT
    data_dir: Path = Path("mq-data")
    max_connections: int = 1024
    # Requests a client may pipeline on one connection before the broker
    # stops reading from it until a response has been sent.
    max_inflight: int = 32
    max_frame_bytes: int = size_field(DEFAULT_MAX_FRAME_BYTES)
    idle_timeout: float = duration_field(600.0)
    max_fetch_wait: float = duration_field(30.0)
    maintenance_interval: float = duration_field(1.0)
    max_partitions: int = 1024
    topic_defaults: TopicConfig = field(default_factory=TopicConfig)
    groups: GroupConfig = field(default_factory=GroupConfig)

    def __post_init__(self) -> None:
        if not 0 <= self.port <= 65535:
            raise ValueError("port must be in [0, 65535]")
        if self.max_connections < 1:
            raise ValueError("max_connections must be at least 1")
        if self.max_inflight < 1:
            raise ValueError("max_inflight must be at least 1")
        if self.max_frame_bytes < 1024:
            raise ValueError("max_frame_bytes must be at least 1KiB")
        if self.topic_defaults.max_batch_bytes > self.max_frame_bytes - FRAME_HEADROOM:
            raise ValueError(
                "topic_defaults.max_batch_bytes must leave 1KiB of max_frame_bytes"
            )
        if self.idle_timeout <= 0 or self.maintenance_interval <= 0:
            raise ValueError("idle_timeout and maintenance_interval must be positive")
        if self.max_partitions < 1:
            raise ValueError("max_partitions must be at least 1")
