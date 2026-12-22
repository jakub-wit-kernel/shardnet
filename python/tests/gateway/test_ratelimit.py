# SPDX-License-Identifier: Apache-2.0
"""Token buckets, sliding windows, keyed tables and Retry-After values."""

from __future__ import annotations

import pytest

from shardnet.gateway.ratelimit import (
    KeyedLimiter,
    SlidingWindow,
    TokenBucket,
    retry_after,
)


def admitted(limiter: TokenBucket | SlidingWindow, now: float, n: int) -> int:
    return sum(limiter.take(now) == 0.0 for _ in range(n))


def test_token_bucket_allows_a_burst_then_the_rate() -> None:
    bucket = TokenBucket(rate=2.0, burst=5)
    assert admitted(bucket, 0.0, 10) == 5
    assert bucket.take(0.0) == pytest.approx(0.5)
    assert admitted(bucket, 0.5, 2) == 1
    assert admitted(bucket, 10.0, 10) == 5


def test_token_bucket_wait_is_time_to_the_next_token() -> None:
    bucket = TokenBucket(rate=4.0, burst=1)
    assert bucket.take(0.0) == 0.0
    assert bucket.take(0.1) == pytest.approx(0.15)
    assert bucket.take(0.25) == 0.0


def test_token_bucket_ignores_a_clock_going_backwards() -> None:
    bucket = TokenBucket(rate=1.0, burst=1, now=10.0)
    assert bucket.take(10.0) == 0.0
    assert bucket.take(5.0) > 0


def test_token_bucket_validation() -> None:
    with pytest.raises(ValueError, match="token bucket"):
        TokenBucket(rate=0, burst=1)


def test_sliding_window_counts_within_a_window() -> None:
    window = SlidingWindow(limit=10, window=1.0)
    assert admitted(window, 0.0, 15) == 10
    wait = window.take(0.5)
    assert wait > 0.5


def test_sliding_window_weights_the_previous_window() -> None:
    window = SlidingWindow(limit=10, window=1.0)
    assert admitted(window, 0.0, 10) == 10
    # 25% into the next window, 75% of the previous 10 still counts.
    assert admitted(window, 1.25, 10) == 2
    assert admitted(window, 1.75, 10) == 5


def test_sliding_window_has_no_burst_at_window_edges() -> None:
    window = SlidingWindow(limit=10, window=1.0)
    assert admitted(window, 0.99, 10) == 10
    # A fixed window would allow 10 more at 1.0.
    assert admitted(window, 1.0, 10) == 0


def test_sliding_window_forgets_after_two_windows() -> None:
    window = SlidingWindow(limit=3, window=1.0)
    admitted(window, 0.0, 3)
    assert admitted(window, 2.0, 5) == 3


def test_sliding_window_waits_are_accurate() -> None:
    for start, burst in [(0.0, 10), (1.3, 7)]:
        window = SlidingWindow(limit=10, window=1.0)
        now = start
        admitted(window, now, burst)
        admitted(window, now + 1.0, 10)
        later = now + 1.0
        wait = window.take(later)
        assert wait > 0
        # Retrying just before the wait is up fails, just after succeeds.
        assert window.take(later + wait - 0.01) > 0
        assert window.take(later + wait + 0.01) == 0.0


def test_sliding_window_validation() -> None:
    with pytest.raises(ValueError, match="sliding window"):
        SlidingWindow(limit=0, window=1.0)


@pytest.mark.parametrize(
    ("wait", "header"), [(0.01, "1"), (1.0, "1"), (1.2, "2"), (59.5, "60")]
)
def test_retry_after_rounds_up(wait: float, header: str) -> None:
    assert retry_after(wait) == header


def test_keys_are_limited_independently() -> None:
    limiter = KeyedLimiter("token_bucket", limit=2, period=1.0)
    assert [limiter.check("a", 0.0) == 0 for _ in range(3)] == [True, True, False]
    assert limiter.check("b", 0.0) == 0
    assert limiter.rejected == 1


def test_burst_defaults_to_the_limit() -> None:
    limiter = KeyedLimiter("token_bucket", limit=3, period=60.0)
    assert sum(limiter.check("k", 0.0) == 0 for _ in range(5)) == 3
    burst = KeyedLimiter("token_bucket", limit=3, period=60.0, burst=5)
    assert sum(burst.check("k", 0.0) == 0 for _ in range(9)) == 5


def test_key_table_is_bounded_lru() -> None:
    limiter = KeyedLimiter("sliding_window", limit=1, period=10.0, max_keys=2)
    limiter.check("a", 0.0)
    limiter.check("b", 0.0)
    limiter.check("a", 0.0)  # "a" is now the most recent
    limiter.check("c", 0.0)  # evicts "b"
    assert len(limiter) == 2
    assert limiter.check("a", 0.0) > 0
    # "b" was forgotten, so it starts afresh.
    assert limiter.check("b", 0.0) == 0


def test_keyed_limiter_validates_eagerly() -> None:
    with pytest.raises(ValueError, match="sliding window"):
        KeyedLimiter("sliding_window", limit=0, period=1.0)
    with pytest.raises(ValueError, match="max_keys"):
        KeyedLimiter("token_bucket", limit=1, period=1.0, max_keys=0)
