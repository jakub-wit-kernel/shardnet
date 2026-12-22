# SPDX-License-Identifier: Apache-2.0
"""``RuntimeConfig`` defaults and the checks it shares with ``sn_server_create``."""

from __future__ import annotations

from typing import Any

import pytest

from shardnet.common.config import build
from shardnet.common.errors import ConfigError
from shardnet.runtime.config import (
    MAX_DATAGRAM,
    MAX_READ_CHUNK,
    RuntimeConfig,
    default_workers,
)


def test_defaults_match_sn_config_init() -> None:
    cfg = RuntimeConfig()
    assert cfg.host == "0.0.0.0"
    assert cfg.tcp_port == 0
    assert cfg.udp_port == -1
    assert cfg.max_conns_per_worker == 10000
    assert cfg.read_chunk == 64 * 1024
    assert cfg.max_pending_out == 1 << 20
    assert cfg.max_pending_in == 1 << 20
    assert cfg.udp_max_datagram == 2048
    assert cfg.idle_timeout == 0
    assert cfg.backlog == 1024
    assert cfg.tcp_enabled
    assert not cfg.udp_enabled


def test_default_workers_is_positive() -> None:
    assert default_workers() >= 1


def test_build_accepts_units() -> None:
    cfg = build(
        RuntimeConfig,
        {
            "read_chunk": "16KiB",
            "max_pending_out": "2MiB",
            "idle_timeout": "1m30s",
            "udp_port": "0",
        },
    )
    assert cfg.read_chunk == 16 * 1024
    assert cfg.max_pending_out == 2 << 20
    assert cfg.idle_timeout == 90.0
    assert cfg.udp_enabled


@pytest.mark.parametrize(
    ("changes", "key"),
    [
        ({"workers": 0}, "workers"),
        ({"workers": 1025}, "workers"),
        ({"tcp_port": 65536}, "tcp_port"),
        ({"tcp_port": -2}, "tcp_port"),
        ({"udp_port": 70000}, "udp_port"),
        ({"tcp_port": -1, "udp_port": -1}, "tcp_port"),
        ({"max_conns_per_worker": 0}, "max_conns_per_worker"),
        ({"read_chunk": 0}, "read_chunk"),
        ({"read_chunk": MAX_READ_CHUNK + 1}, "read_chunk"),
        ({"max_pending_out": 0}, "max_pending_out"),
        ({"max_pending_in": 0}, "max_pending_in"),
        ({"udp_port": 0, "udp_max_datagram": 0}, "udp_max_datagram"),
        ({"udp_port": 0, "udp_max_datagram": MAX_DATAGRAM + 1}, "udp_max_datagram"),
        ({"idle_timeout": -1.0}, "idle_timeout"),
        ({"backlog": 0}, "backlog"),
    ],
)
def test_rejects_what_sn_server_create_rejects(
    changes: dict[str, Any], key: str
) -> None:
    with pytest.raises(ConfigError) as info:
        RuntimeConfig(**changes)
    assert info.value.key == key


def test_datagram_limit_is_ignored_without_udp() -> None:
    assert RuntimeConfig(udp_max_datagram=0).udp_max_datagram == 0


def test_build_reports_errors_as_config_errors() -> None:
    with pytest.raises(ConfigError, match="workers"):
        build(RuntimeConfig, {"workers": "0"})
    with pytest.raises(ConfigError, match="unknown setting"):
        build(RuntimeConfig, {"worker": 2})


def test_replace_validates() -> None:
    cfg = RuntimeConfig()
    assert cfg.replace(tcp_port=7000).tcp_port == 7000
    with pytest.raises(ConfigError):
        cfg.replace(workers=-1)
