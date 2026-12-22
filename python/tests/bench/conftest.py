# SPDX-License-Identifier: Apache-2.0
"""Fixtures for the bench tests."""

from __future__ import annotations

import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

ECHO_SERVER = Path(__file__).with_name("echo_server.py")


@pytest.fixture
def echo_ports() -> Iterator[tuple[int, int]]:
    """A real echo server process: (tcp_port, udp_port).

    Synchronous code under test (the CLI, worker processes) blocks the
    calling thread, so the server must not share the test's event loop.
    """
    proc = subprocess.Popen(  # noqa: S603 - our own script
        [sys.executable, str(ECHO_SERVER)],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        line = proc.stdout.readline().split()
        assert line[:1] == ["listening"], line
        ports = dict(p.split("=") for p in line[1:])
        yield int(ports["tcp"]), int(ports["udp"])
    finally:
        proc.terminate()
        proc.communicate(timeout=10)
