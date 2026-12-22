# SPDX-License-Identifier: Apache-2.0
"""Exception hierarchy shared by all shardnet packages."""

from __future__ import annotations

__all__ = [
    "ConfigError",
    "ProtocolError",
    "ShardnetError",
]


class ShardnetError(Exception):
    """Base class for every error raised on purpose by shardnet."""


class ConfigError(ShardnetError, ValueError):
    """A configuration value is missing, malformed or out of range.

    ``key`` names the offending setting (dotted for nested tables) so the
    message can point the operator at the right line of a config file.
    """

    def __init__(self, key: str, message: str) -> None:
        super().__init__(f"{key}: {message}")
        self.key = key
        self.message = message


class ProtocolError(ShardnetError):
    """A peer sent bytes that violate the wire protocol being spoken."""
