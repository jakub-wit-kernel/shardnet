# SPDX-License-Identifier: Apache-2.0
"""HTTP dates (RFC 9110 5.6.7) and a per-second cache for the Date header.

Every response carries a ``Date`` field. Formatting one costs a
``gmtime`` and string building per response, so :class:`DateCache`
reuses the text for the rest of the wall-clock second.
"""

from __future__ import annotations

import email.utils
import time
from collections.abc import Callable
from datetime import UTC

__all__ = ["DateCache", "format_http_date", "parse_http_date"]


def format_http_date(timestamp: float) -> str:
    """IMF-fixdate, e.g. ``Sun, 06 Nov 1994 08:49:37 GMT``."""
    return email.utils.formatdate(timestamp, usegmt=True)


def parse_http_date(text: str) -> float | None:
    """Seconds since the epoch, or None for an unparsable date.

    Accepts the three formats RFC 9110 requires recipients to accept
    (IMF-fixdate, RFC 850 and asctime).
    """
    try:
        parsed = email.utils.parsedate_to_datetime(text.strip())
    except (TypeError, ValueError, IndexError):
        return None
    if parsed.tzinfo is None:
        # asctime carries no zone, and HTTP dates are always UTC.
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.timestamp()


class DateCache:
    """The current ``Date`` header value, recomputed once per second.

    ``clock`` is injectable so tests can move time without sleeping.
    """

    __slots__ = ("_clock", "_second", "_text")

    def __init__(self, clock: Callable[[], float] = time.time) -> None:
        self._clock = clock
        self._second = -1
        self._text = ""

    def now(self) -> str:
        second = int(self._clock())
        if second != self._second:
            self._second = second
            self._text = format_http_date(second)
        return self._text
