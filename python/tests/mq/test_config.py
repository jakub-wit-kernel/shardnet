# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.common.config import build
from shardnet.common.errors import ConfigError
from shardnet.mq.config import FsyncPolicy, TopicConfig


def test_defaults() -> None:
    cfg = TopicConfig()
    assert cfg.fsync is FsyncPolicy.INTERVAL
    assert cfg.retention_bytes is None
    assert cfg.segment_ms == 7 * 86400 * 1000
    assert cfg.fsync_interval_ms == 1000


def test_overrides_accept_units_and_none() -> None:
    cfg = TopicConfig().with_overrides(
        {
            "segment_bytes": "1MiB",
            "retention_age": "none",
            "retention_bytes": "10MiB",
            "fsync": "always",
            "segment_age": "90s",
        }
    )
    assert cfg.segment_bytes == 1024 * 1024
    assert cfg.retention_ms is None
    assert cfg.retention_bytes == 10 * 1024 * 1024
    assert cfg.fsync is FsyncPolicy.ALWAYS
    assert cfg.segment_ms == 90_000


def test_string_round_trip() -> None:
    cfg = TopicConfig(segment_bytes=4096, retention_age=None, max_batch_bytes=1024)
    strings = cfg.to_strings()
    assert strings["retention_age"] == "none"
    assert strings["fsync"] == "interval"
    assert TopicConfig().with_overrides(strings) == cfg


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"segment_bytes": "100"}, "at least 1KiB"),
        ({"max_batch_bytes": "2MiB", "segment_bytes": "1MiB"}, "must not exceed"),
        ({"max_batch_bytes": "10"}, "64 bytes"),
        ({"index_interval_bytes": "0"}, "positive"),
        ({"retention_age": "0s"}, "positive"),
        ({"segment_age": "0"}, "positive"),
        ({"fsync_interval": "0"}, "positive"),
        ({"fsync": "sometimes"}, "expected one of"),
        ({"colour": "blue"}, "unknown setting"),
    ],
)
def test_invalid_settings(overrides: dict[str, str], message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        TopicConfig().with_overrides(overrides)


def test_build_from_toml_table() -> None:
    cfg = build(TopicConfig, {"fsync": "NEVER", "max_batch_bytes": "1KiB"})
    assert cfg.fsync is FsyncPolicy.NEVER
