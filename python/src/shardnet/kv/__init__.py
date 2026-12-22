# SPDX-License-Identifier: Apache-2.0
"""An in-memory key-value server that speaks the Redis wire protocol.

The server runs on a single asyncio loop, so every command executes
atomically with respect to the keyspace. See ``docs/kv.md`` for the
supported command subset, configuration and file formats.
"""

from __future__ import annotations
