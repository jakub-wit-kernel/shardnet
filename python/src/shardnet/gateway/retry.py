# SPDX-License-Identifier: Apache-2.0
"""When a failed upstream attempt may be retried, and how long to wait.

Retrying is only safe when the upstream cannot have acted on the
request. If nothing was sent (the connect failed), any request may go
to another endpoint. Once the request is out, a retry repeats it, which
is only acceptable for idempotent methods (RFC 9110 9.2.2), and only if
the body can be sent again: the gateway streams bodies instead of
buffering them, so a request whose body has started flowing cannot be
replayed at all.

Retries add load exactly when an upstream is struggling. A
:class:`RetryBudget` caps them at a fraction of recent requests, so a
failing upstream sees at most ``1 + ratio`` times its normal traffic
instead of ``1 + retries`` times (a retry storm).

Backoff uses "full jitter": a uniform delay between zero and an
exponentially growing cap, which spreads the retries of many clients
that failed at the same moment.
"""

from __future__ import annotations

import enum
import math
import random
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

__all__ = [
    "IDEMPOTENT_METHODS",
    "Attempt",
    "Backoff",
    "Failure",
    "RetryBudget",
    "may_retry",
]

IDEMPOTENT_METHODS = frozenset({"GET", "HEAD", "OPTIONS", "TRACE", "PUT", "DELETE"})


class Failure(enum.Enum):
    """How an attempt failed."""

    CONNECT = "connect"
    """No connection: nothing was sent."""
    RESET = "reset"
    """The connection broke before a response head arrived."""
    TIMEOUT = "timeout"
    """No response head within the response timeout."""
    STATUS = "status"
    """The upstream answered with a retryable status."""


@dataclass(slots=True)
class Attempt:
    """What one attempt did, as far as retry safety is concerned."""

    method: str
    sent: bool = False
    """Any byte of the request reached the socket."""
    body_started: bool = False
    """Any byte of the request body was consumed from the client."""


def may_retry(attempt: Attempt, failure: Failure) -> bool:
    """Whether retrying after ``failure`` cannot repeat a side effect."""
    if attempt.body_started:
        return False
    if failure is Failure.CONNECT or not attempt.sent:
        return True
    return attempt.method in IDEMPOTENT_METHODS


@dataclass(slots=True)
class Backoff:
    """Full-jitter exponential backoff."""

    base: float = 0.025
    cap: float = 0.25
    rng: random.Random = field(default_factory=random.Random)

    def delay(self, retry: int) -> float:
        """The pause before retry number ``retry`` (counting from 1)."""
        if self.base <= 0:
            return 0.0
        ceiling = min(self.cap, self.base * 2 ** max(0, retry - 1))
        return self.rng.uniform(0.0, ceiling)


class RetryBudget:
    """Allows retries up to ``ratio`` of the requests in a sliding window.

    The window is split into ``buckets`` slots that expire one at a
    time, so the budget follows traffic smoothly. ``min_retries`` per
    window are always allowed, so a quiet upstream can still retry.
    """

    def __init__(
        self,
        *,
        ratio: float = 0.2,
        min_retries: int = 3,
        window: float = 10.0,
        buckets: int = 10,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if ratio < 0 or min_retries < 0 or window <= 0 or buckets < 1:
            raise ValueError("invalid retry budget")
        self.ratio = ratio
        self.min_retries = min_retries
        self._width = window / buckets
        self._requests = [0] * buckets
        self._retries = [0] * buckets
        self._clock = clock
        self._slot = self._current_slot()
        self.denied = 0

    def _current_slot(self) -> int:
        return math.floor(self._clock() / self._width)

    def _advance(self) -> int:
        """Clear the slots that expired since the last call; return the index."""
        slot = self._current_slot()
        n = len(self._requests)
        for stale in range(max(self._slot + 1, slot - n + 1), slot + 1):
            self._requests[stale % n] = 0
            self._retries[stale % n] = 0
        self._slot = max(self._slot, slot)
        return self._slot % n

    def record_request(self) -> None:
        """Count one original (not retried) request."""
        self._requests[self._advance()] += 1

    def try_retry(self) -> bool:
        """Spend budget on one retry; False if the budget is exhausted."""
        index = self._advance()
        allowed = max(self.min_retries, self.ratio * sum(self._requests))
        if sum(self._retries) + 1 > allowed:
            self.denied += 1
            return False
        self._retries[index] += 1
        return True

    def status(self) -> dict[str, Any]:
        self._advance()
        return {
            "requests": sum(self._requests),
            "retries": sum(self._retries),
            "denied": self.denied,
        }
