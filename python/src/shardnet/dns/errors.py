# SPDX-License-Identifier: Apache-2.0
"""Exceptions raised by the DNS package.

Decoding never raises anything but :class:`WireError` for bad bytes and
:class:`TextError` for bad presentation text, so a server can catch one
type per input path and turn it into FORMERR or a parse error.
"""

from __future__ import annotations

from shardnet.common.errors import ProtocolError, ShardnetError

__all__ = ["DnsError", "TextError", "WireError", "ZoneError", "ZoneSyntaxError"]


class DnsError(ShardnetError):
    """Base class for every error raised by :mod:`shardnet.dns`."""


class WireError(DnsError, ProtocolError):
    """Wire-format data is truncated, malformed or violates a limit."""


class TextError(DnsError, ValueError):
    """Presentation-format text (a name, a record, a zone line) is invalid."""


class ZoneSyntaxError(TextError):
    """A zone file is malformed; carries the file name and line number."""

    def __init__(self, source: str, line: int, message: str) -> None:
        super().__init__(f"{source}:{line}: {message}")
        self.source = source
        self.line = line
        self.message = message


class ZoneError(DnsError):
    """Zone data is inconsistent: every problem found is in ``problems``."""

    def __init__(self, origin: str, problems: list[str]) -> None:
        super().__init__(f"zone {origin}: " + "; ".join(problems))
        self.origin = origin
        self.problems = problems
