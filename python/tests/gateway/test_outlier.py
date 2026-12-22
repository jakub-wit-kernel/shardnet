# SPDX-License-Identifier: Apache-2.0
"""Passive outlier detection: ejection thresholds and exponential backoff."""

from __future__ import annotations

from shardnet.gateway.endpoint import Endpoint
from shardnet.gateway.outlier import OutlierDetector, OutlierPolicy

POLICY = OutlierPolicy(
    consecutive_5xx=3,
    consecutive_connect_failures=2,
    base_ejection=10.0,
    max_ejection=60.0,
    max_ejected_percent=50,
)


def pool(
    n: int = 4, policy: OutlierPolicy = POLICY
) -> tuple[list[Endpoint], OutlierDetector]:
    eps = [Endpoint(f"10.0.0.{i}", 80, slow_start=5.0) for i in range(n)]
    return eps, OutlierDetector(policy, eps)


def test_consecutive_5xx_eject() -> None:
    (ep, *_), detector = pool()
    assert not detector.server_error(ep, 0.0)
    assert not detector.server_error(ep, 0.0)
    assert detector.server_error(ep, 0.0)
    assert not ep.available(9.9)
    assert ep.available(10.0)


def test_a_success_resets_the_streak() -> None:
    (ep, *_), detector = pool()
    detector.server_error(ep, 0.0)
    detector.server_error(ep, 0.0)
    detector.success(ep)
    assert not detector.server_error(ep, 0.0)
    assert ep.available(0.0)


def test_connect_failures_have_their_own_threshold() -> None:
    (ep, *_), detector = pool()
    assert not detector.connect_failure(ep, 0.0)
    assert detector.connect_failure(ep, 0.0)
    assert ep.ejected(5.0)


def test_ejections_back_off_exponentially_up_to_the_cap() -> None:
    (ep, *_), detector = pool()
    now = 0.0
    durations = []
    for _ in range(5):
        detector.connect_failure(ep, now)
        assert detector.connect_failure(ep, now)
        durations.append(ep.ejected_until - now)
        now = ep.ejected_until
    assert durations == [10.0, 20.0, 40.0, 60.0, 60.0]
    assert ep.ejections == 5


def test_backoff_resets_after_a_quiet_period() -> None:
    (ep, *_), detector = pool()
    detector.connect_failure(ep, 0.0)
    detector.connect_failure(ep, 0.0)
    detector.connect_failure(ep, 10.0)
    detector.connect_failure(ep, 10.0)
    assert ep.ejected_until == 30.0
    # In service for max_ejection since the last ejection ended.
    detector.connect_failure(ep, 90.0)
    detector.connect_failure(ep, 90.0)
    assert ep.ejected_until == 100.0


def test_ejection_ends_with_slow_start() -> None:
    (ep, *_), detector = pool()
    for _ in range(3):
        detector.server_error(ep, 0.0)
    assert ep.slow_start_factor(10.0) == 0.1
    assert ep.slow_start_factor(12.5) == 0.5
    assert ep.slow_start_factor(15.0) == 1.0


def test_max_ejected_percent_protects_the_pool() -> None:
    eps, detector = pool(4)
    ejected = [
        detector.connect_failure(ep, 0.0) or detector.connect_failure(ep, 0.0)
        for ep in eps
    ]
    assert ejected == [True, True, False, False]
    assert sum(ep.available(1.0) for ep in eps) == 2


def test_a_single_endpoint_can_always_be_ejected() -> None:
    (ep,), detector = pool(1)
    detector.connect_failure(ep, 0.0)
    assert detector.connect_failure(ep, 0.0)


def test_disabled_checks_never_eject() -> None:
    (ep, *_), detector = pool(
        policy=OutlierPolicy(consecutive_5xx=0, consecutive_connect_failures=0)
    )
    for _ in range(100):
        assert not detector.server_error(ep, 0.0)
        assert not detector.connect_failure(ep, 0.0)


def test_eject_callback_reports_the_duration() -> None:
    seen: list[tuple[str, float]] = []
    eps = [Endpoint("a", 1), Endpoint("b", 1)]
    detector = OutlierDetector(
        POLICY, eps, on_eject=lambda ep, d: seen.append((ep.key, d))
    )
    detector.connect_failure(eps[0], 0.0)
    detector.connect_failure(eps[0], 0.0)
    assert seen == [("a:1", 10.0)]


def test_failures_while_ejected_do_not_extend_the_ejection() -> None:
    (ep, *_), detector = pool()
    for _ in range(3):
        detector.server_error(ep, 0.0)
    for _ in range(3):
        assert not detector.server_error(ep, 5.0)
    assert ep.ejected_until == 10.0
