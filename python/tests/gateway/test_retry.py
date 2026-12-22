# SPDX-License-Identifier: Apache-2.0
"""Retry safety rules, jittered backoff and the retry budget."""

from __future__ import annotations

import random

import pytest

from shardnet.gateway.retry import Attempt, Backoff, Failure, may_retry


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
