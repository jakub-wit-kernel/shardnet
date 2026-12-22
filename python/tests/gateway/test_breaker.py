# SPDX-License-Identifier: Apache-2.0
"""Circuit-breaker state transitions, driven by an injected clock."""

from __future__ import annotations

import pytest

from shardnet.gateway.breaker import BreakerState, CircuitBreaker, Ticket


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def make(clock: FakeClock, **kwargs: int | float) -> CircuitBreaker:
    options: dict[str, int | float] = {
        "failure_threshold": 3,
        "open_timeout": 10.0,
        "half_open_requests": 2,
        "success_threshold": 2,
    }
    options.update(kwargs)
    return CircuitBreaker(clock=clock, **options)  # type: ignore[arg-type]


def take(breaker: CircuitBreaker) -> Ticket:
    ticket = breaker.acquire()
    assert ticket is not None
    return ticket


def fail(breaker: CircuitBreaker, n: int = 1) -> None:
    for _ in range(n):
        breaker.record(take(breaker), success=False)


def test_starts_closed_and_admits() -> None:
    breaker = make(FakeClock())
    assert breaker.state is BreakerState.CLOSED
    assert breaker.acquire() == Ticket(0, trial=False)


def test_consecutive_failures_open_the_breaker() -> None:
    breaker = make(FakeClock())
    fail(breaker, 2)
    assert breaker.state is BreakerState.CLOSED
    fail(breaker)
    assert breaker.state is BreakerState.OPEN
    assert breaker.acquire() is None
    assert breaker.opened == 1


def test_a_success_resets_the_failure_count() -> None:
    breaker = make(FakeClock())
    fail(breaker, 2)
    breaker.record(take(breaker), success=True)
    fail(breaker, 2)
    assert breaker.state is BreakerState.CLOSED


def test_open_becomes_half_open_after_the_timeout() -> None:
    clock = FakeClock()
    breaker = make(clock)
    fail(breaker, 3)
    clock.now += 9.9
    assert breaker.state is BreakerState.OPEN
    assert breaker.retry_after() == pytest.approx(0.1)
    clock.now += 0.1
    assert breaker.state is BreakerState.HALF_OPEN
    assert breaker.retry_after() == 0.0


def test_half_open_admits_a_limited_trial_budget() -> None:
    clock = FakeClock()
    breaker = make(clock)
    fail(breaker, 3)
    clock.now += 10
    first, second = take(breaker), take(breaker)
    assert first.trial
    assert second.trial
    assert breaker.acquire() is None
    # Returning a ticket without an outcome frees its slot.
    breaker.release(first)
    assert breaker.acquire() is not None


def test_enough_successful_trials_close_the_breaker() -> None:
    clock = FakeClock()
    breaker = make(clock)
    fail(breaker, 3)
    clock.now += 10
    a, b = take(breaker), take(breaker)
    breaker.record(a, success=True)
    assert breaker.state is BreakerState.HALF_OPEN
    breaker.record(b, success=True)
    assert breaker.state is BreakerState.CLOSED
    assert not take(breaker).trial


def test_a_failed_trial_reopens_for_a_full_timeout() -> None:
    clock = FakeClock()
    breaker = make(clock)
    fail(breaker, 3)
    clock.now += 10
    trial = take(breaker)
    clock.now += 3
    breaker.record(trial, success=False)
    assert breaker.state is BreakerState.OPEN
    assert breaker.retry_after() == pytest.approx(10.0)
    assert breaker.opened == 2


def test_outcomes_from_an_older_generation_are_ignored() -> None:
    clock = FakeClock()
    breaker = make(clock)
    slow = take(breaker)
    fail(breaker, 3)
    clock.now += 10
    assert breaker.state is BreakerState.HALF_OPEN
    # A request admitted while closed finishing now is not a trial.
    breaker.record(slow, success=True)
    breaker.record(slow, success=True)
    assert breaker.state is BreakerState.HALF_OPEN
    breaker.release(slow)
    assert take(breaker).trial


def test_release_of_a_closed_ticket_is_harmless() -> None:
    breaker = make(FakeClock())
    breaker.release(take(breaker))
    assert breaker.state is BreakerState.CLOSED


def test_status_snapshot() -> None:
    clock = FakeClock()
    breaker = make(clock)
    fail(breaker, 3)
    status = breaker.status()
    assert status["state"] == "open"
    assert status["opened"] == 1
    assert status["retry_after"] == 10.0


def test_thresholds_are_validated() -> None:
    with pytest.raises(ValueError, match="at least 1"):
        CircuitBreaker(failure_threshold=0)
