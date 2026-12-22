# SPDX-License-Identifier: Apache-2.0
"""Broker fixtures for the mq tests: a real broker on 127.0.0.1, port 0."""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest

from shardnet.common.config import build
from shardnet.mq.broker import Broker
from shardnet.mq.config import BrokerConfig

from .helpers import RawConnection

StartBroker = Callable[..., Awaitable[Broker]]
OpenRaw = Callable[[Broker], Awaitable[RawConnection]]


def broker_config(data_dir: Path, **overrides: Any) -> BrokerConfig:
    """Small, fast settings: tiny segments and sub-second group timeouts."""
    settings: dict[str, Any] = {
        "host": "127.0.0.1",
        "port": 0,
        "data_dir": str(data_dir),
        "maintenance_interval": "50ms",
        "topic_defaults": {"segment_bytes": "64KiB", "max_batch_bytes": "16KiB"},
        "groups": {
            "min_session_timeout": "50ms",
            "check_interval": "20ms",
            "offsets_fsync": False,
        },
    }
    for key, value in overrides.items():
        if isinstance(value, dict):
            settings[key] = {**settings.get(key, {}), **value}
        else:
            settings[key] = value
    return build(BrokerConfig, settings)


@pytest.fixture
async def start_broker(tmp_path: Path) -> AsyncIterator[StartBroker]:
    """Factory that starts brokers and stops whatever is still running."""
    running: list[Broker] = []

    async def start(data_dir: Path | None = None, **overrides: Any) -> Broker:
        broker = Broker(broker_config(data_dir or tmp_path / "data", **overrides))
        await broker.start()
        running.append(broker)
        return broker

    yield start
    for broker in running:
        await broker.stop(drain=1.0)


@pytest.fixture
async def broker(start_broker: StartBroker) -> Broker:
    return await start_broker()


@pytest.fixture
async def open_raw() -> AsyncIterator[OpenRaw]:
    """Factory for raw connections that are closed after the test."""
    opened: list[RawConnection] = []

    async def open_(broker: Broker) -> RawConnection:
        conn = await RawConnection.open(broker.port)
        opened.append(conn)
        return conn

    yield open_
    for conn in opened:
        await conn.close()
