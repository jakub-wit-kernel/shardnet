# SPDX-License-Identifier: Apache-2.0
"""Retry safety rules, jittered backoff and the retry budget."""

from __future__ import annotations

import random

import pytest

from shardnet.gateway.retry import Attempt, Backoff, Failure, RetryBudget, may_retry


@pytest.mark.parametrize("method", ["GET", "POST", "PATCH", "DELETE"])
def test_connect_failures_are_always_retryable(method: str) -> None:
    assert may_retry(Attempt(method), Failure.CONNECT)


@pytest.mark.parametrize("failure", [Failure.RESET, Failure.TIMEOUT, Failure.STATUS])
def test_sent_idempotent_requests_are_retryable(failure: Failure) -> None:
    for method in ("GET", "HEAD", "OPTIONS", "PUT", "DELETE", "TRACE"):
        assert may_retry(Attempt(method, sent=True), failure)


@pytest.mark.parametrize("failure", [Failure.RESET, Failure.TIMEOUT, Failure.STATUS])
def test_sent_non_idempotent_requests_are_not(failure: Failure) -> None:
    for method in ("POST", "PATCH", "CONNECT"):
        assert not may_retry(Attempt(method, sent=True), failure)


def test_unsent_requests_are_retryable_whatever_the_method() -> None:
    assert may_retry(Attempt("POST", sent=False), Failure.RESET)


def test_a_streamed_body_cannot_be_replayed() -> None:
    attempt = Attempt("PUT", sent=True, body_started=True)
    assert not may_retry(attempt, Failure.STATUS)
    assert not may_retry(attempt, Failure.CONNECT)


def test_backoff_is_jittered_below_an_exponential_cap() -> None:
    backoff = Backoff(base=0.1, cap=0.5, rng=random.Random(3))
    for retry, ceiling in [(1, 0.1), (2, 0.2), (3, 0.4), (4, 0.5), (9, 0.5)]:
        delays = [backoff.delay(retry) for _ in range(200)]
        assert all(0.0 <= d <= ceiling for d in delays)
        assert max(delays) > ceiling * 0.8
        assert min(delays) < ceiling * 0.2


def test_zero_base_disables_backoff() -> None:
    assert Backoff(base=0.0).delay(5) == 0.0


class FakeClock:
    def __init__(self) -> None:
        self.now = 500.0

    def __call__(self) -> float:
        return self.now


def test_budget_allows_a_ratio_of_requests() -> None:
    budget = RetryBudget(ratio=0.1, min_retries=0, window=10.0, clock=FakeClock())
    for _ in range(100):
        budget.record_request()
    allowed = sum(budget.try_retry() for _ in range(50))
    assert allowed == 10
    assert budget.denied == 40
    assert budget.status() == {"requests": 100, "retries": 10, "denied": 40}


def test_budget_has_a_floor_for_quiet_upstreams() -> None:
    budget = RetryBudget(ratio=0.1, min_retries=3, clock=FakeClock())
    budget.record_request()
    assert [budget.try_retry() for _ in range(4)] == [True, True, True, False]


def test_budget_refills_as_the_window_slides() -> None:
    clock = FakeClock()
    budget = RetryBudget(ratio=0.5, min_retries=0, window=10.0, buckets=10, clock=clock)
    for _ in range(10):
        budget.record_request()
    assert sum(budget.try_retry() for _ in range(10)) == 5
    clock.now += 5
    # Old requests still count, the retries too: nothing new is allowed.
    assert not budget.try_retry()
    for _ in range(10):
        budget.record_request()
    assert sum(budget.try_retry() for _ in range(10)) == 5
    clock.now += 5.5
    # The first batch and its retries have expired.
    assert budget.status()["requests"] == 10
    assert budget.status()["retries"] == 5
    clock.now += 100
    assert budget.status() == {"requests": 0, "retries": 0, "denied": 11}


def test_zero_ratio_and_floor_disables_retries() -> None:
    budget = RetryBudget(ratio=0.0, min_retries=0, clock=FakeClock())
    budget.record_request()
    assert not budget.try_retry()


def test_invalid_budget() -> None:
    with pytest.raises(ValueError, match="invalid retry budget"):
        RetryBudget(window=0)
