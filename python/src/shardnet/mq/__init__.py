# SPDX-License-Identifier: Apache-2.0
"""Persistent, log-structured message broker with topics and consumer groups.

The broker stores every topic partition as an append-only log split into
segment files, speaks a small length-prefixed binary protocol over TCP,
and coordinates consumer groups (join, sync, heartbeat, offset commits)
in the same process. Everything runs on one asyncio event loop and uses
only the standard library.
"""

from __future__ import annotations

from .errors import ErrorCode, MQError

__all__ = ["ErrorCode", "MQError"]
