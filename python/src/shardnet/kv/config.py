# SPDX-License-Identifier: Apache-2.0
"""Server settings, loadable from TOML, the environment or the CLI.

Field names are Redis's configuration names with dashes turned into
underscores (``maxmemory-policy`` is ``maxmemory_policy``), so a setting
reads the same in a TOML file, in ``SHARDNET_KV_*`` environment
variables and in CONFIG GET/SET.
"""

from __future__ import annotations

from dataclasses import dataclass

from shardnet.common.config import duration_field, size_field

__all__ = ["KVConfig"]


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
    # Close clients idle for this long; 0 disables.
    timeout: float = duration_field(0.0)
    # Largest bulk string a client may send.
    proto_max_bulk_len: int = size_field(512 * 1024 * 1024)

    def __post_init__(self) -> None:
        if not 1 <= self.databases <= 1024:
            raise ValueError("databases must be between 1 and 1024")
        if not 0 <= self.port <= 65535:
            raise ValueError("port must be between 0 and 65535")
        if not 1 <= self.hz <= 500:
            raise ValueError("hz must be between 1 and 500")
        if self.maxclients < 1:
            raise ValueError("maxclients must be at least 1")
        if self.proto_max_bulk_len < 1024 * 1024:
            raise ValueError("proto_max_bulk_len must be at least 1MiB")
