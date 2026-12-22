# SPDX-License-Identifier: Apache-2.0
"""A per-upstream circuit breaker.

Closed, requests flow and consecutive failures are counted; reaching
``failure_threshold`` opens the breaker. Open, every request is refused
at once (the gateway answers 503 without touching the upstream) until
``open_timeout`` has passed. Then the breaker is half-open: at most
``half_open_requests`` trial requests are let through at a time, and
``success_threshold`` successful trials close it again while a single
failed trial reopens it for another ``open_timeout``.

Every admitted request gets a :class:`Ticket` naming the breaker
generation it was admitted in. Outcomes reported with a ticket from an
earlier generation are ignored: a slow request admitted before the
breaker opened must not count as a half-open trial, nor close it.

The clock is injectable so state transitions can be tested without
waiting.
"""

from __future__ import annotations

import enum
import time
from collections.abc import Callable
from typing import Any, NamedTuple

__all__ = ["BreakerState", "CircuitBreaker", "Ticket"]


class BreakerState(enum.Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class Ticket(NamedTuple):
    """Proof that a request was admitted, and in which generation."""

    generation: int
    trial: bool


class CircuitBreaker:
    """Closed / open / half-open state machine with a trial budget."""

    def __init__(
        self,
        *,
        failure_threshold: int = 5,
        open_timeout: float = 10.0,
        half_open_requests: int = 1,
        success_threshold: int = 1,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if failure_threshold < 1 or half_open_requests < 1 or success_threshold < 1:
            raise ValueError("breaker thresholds must be at least 1")
        self.failure_threshold = failure_threshold
        self.open_timeout = open_timeout
        self.half_open_requests = half_open_requests
        self.success_threshold = success_threshold
        self._clock = clock
        self._state = BreakerState.CLOSED
        self._generation = 0
        self._failures = 0
        self._successes = 0
        self._trials = 0
        self._opened_at = 0.0
        self.opened = 0
        """How many times the breaker has opened."""

    @property
    def state(self) -> BreakerState:
        if (
            self._state is BreakerState.OPEN
            and self._clock() - self._opened_at >= self.open_timeout
        ):
            self._transition(BreakerState.HALF_OPEN)
        return self._state

    def acquire(self) -> Ticket | None:
        """Admit a request (returning its ticket) or refuse it (None)."""
        state = self.state
        if state is BreakerState.CLOSED:
            return Ticket(self._generation, trial=False)
        if state is BreakerState.HALF_OPEN and self._trials < self.half_open_requests:
            self._trials += 1
            return Ticket(self._generation, trial=True)
        return None

    def record(self, ticket: Ticket, success: bool) -> None:
        """Report the outcome of an admitted request."""
        if ticket.generation != self._generation:
            return
        if ticket.trial:
            self._trials -= 1
            if not success:
                self._open()
                return
            self._successes += 1
            if self._successes >= self.success_threshold:
                self._transition(BreakerState.CLOSED)
            return
        if success:
            self._failures = 0
            return
        self._failures += 1
        if self._failures >= self.failure_threshold:
            self._open()

    def release(self, ticket: Ticket) -> None:
        """Give a ticket back without an outcome (the client went away)."""
        if ticket.trial and ticket.generation == self._generation:
            self._trials -= 1

    def retry_after(self) -> float:
        """Seconds until an open breaker lets trials through."""
        if self.state is not BreakerState.OPEN:
            return 0.0
        return max(0.0, self._opened_at + self.open_timeout - self._clock())

    def _open(self) -> None:
        self._opened_at = self._clock()
        self.opened += 1
        self._transition(BreakerState.OPEN)

    def _transition(self, state: BreakerState) -> None:
        self._state = state
        self._generation += 1
        self._failures = 0
        self._successes = 0
        self._trials = 0

    def status(self) -> dict[str, Any]:
        """A JSON-ready snapshot for the admin API."""
        return {
            "state": self.state.value,
            "consecutive_failures": self._failures,
            "trials_in_flight": self._trials,
            "opened": self.opened,
            "retry_after": round(self.retry_after(), 3),
        }
