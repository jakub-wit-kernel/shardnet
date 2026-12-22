# SPDX-License-Identifier: Apache-2.0
"""Hash and set values, built on the scannable table.

Python's ``dict`` and ``set`` cannot resume an iteration after the
collection changes, which HSCAN and SSCAN must do. Both values are
therefore :class:`~shardnet.kv.table.ScanTable` instances with a high
load factor: lookups stay a single dict probe, a small hash is one
bucket, and the reversed-bit cursor gives the SCAN guarantee.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Final

from .table import ScanTable

__all__ = ["CONTAINER_LOAD", "HashValue", "SetValue"]

# Entries per bucket before a container table grows.
CONTAINER_LOAD: Final = 16


class HashValue(ScanTable[bytes]):
    """A Redis hash: field -> value."""

    __slots__ = ()

    def __init__(self, items: Iterable[tuple[bytes, bytes]] = ()) -> None:
        super().__init__(load=CONTAINER_LOAD)
        for field, value in items:
            self[field] = value

    def copy(self) -> HashValue:
        return HashValue(self.items())


class SetValue(ScanTable[None]):
    """A Redis set of ``bytes`` members."""

    __slots__ = ()

    def __init__(self, members: Iterable[bytes] = ()) -> None:
        super().__init__(load=CONTAINER_LOAD)
        for member in members:
            self[member] = None

    def add(self, member: bytes) -> bool:
        """Add ``member``; True if it was not already present."""
        if member in self:
            return False
        self[member] = None
        return True

    def discard(self, member: bytes) -> bool:
        """Remove ``member``; True if it was present."""
        if member not in self:
            return False
        self.pop(member)
        return True

    def copy(self) -> SetValue:
        return SetValue(self.keys())
