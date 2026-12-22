# SPDX-License-Identifier: Apache-2.0
"""Fixtures shared by every test package."""

from __future__ import annotations

import io
import logging
from collections.abc import Iterator

import pytest

from shardnet.common.log import configure_logging


@pytest.fixture
def log_stream() -> Iterator[io.StringIO]:
    """Capture shardnet log output as text for the duration of a test."""
    stream = io.StringIO()
    configure_logging("debug", stream=stream)
    yield stream
    configure_logging("warn", stream=io.StringIO())


@pytest.fixture(autouse=True)
def _quiet_logs() -> None:
    """Keep service logs out of test output unless a test asks for them."""
    logger = logging.getLogger("shardnet")
    if not logger.handlers:
        configure_logging("warn", stream=io.StringIO())
