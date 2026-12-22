# SPDX-License-Identifier: Apache-2.0
"""When a failed upstream attempt may be retried, and how long to wait.

Retrying is only safe when the upstream cannot have acted on the
request. If nothing was sent (the connect failed), any request may go
to another endpoint. Once the request is out, a retry repeats it, which
is only acceptable for idempotent methods (RFC 9110 9.2.2), and only if
the body can be sent again: the gateway streams bodies instead of
buffering them, so a request whose body has started flowing cannot be
replayed at all.

Backoff uses "full jitter": a uniform delay between zero and an
exponentially growing cap, which spreads the retries of many clients
that failed at the same moment.
"""

from __future__ import annotations

import enum
import random
from dataclasses import dataclass, field

__all__ = ["IDEMPOTENT_METHODS", "Attempt", "Backoff", "Failure", "may_retry"]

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
