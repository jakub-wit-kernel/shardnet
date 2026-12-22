# SPDX-License-Identifier: Apache-2.0
"""Endpoint availability, slow start and status snapshots."""

from __future__ import annotations

import pytest

from shardnet.gateway.endpoint import MIN_SLOW_START_FACTOR, Endpoint


def test_new_endpoint_is_available_at_full_weight() -> None:
    ep = Endpoint("127.0.0.1", 8080, 3)
    assert ep.key == "127.0.0.1:8080"
    assert ep.available(0.0)
    assert ep.effective_weight(0.0) == 3


def test_ipv6_key_is_bracketed() -> None:
    assert Endpoint("::1", 80).key == "[::1]:80"


def test_weight_must_be_positive() -> None:
    with pytest.raises(ValueError, match="weight"):
        Endpoint("h", 1, 0)


def test_unhealthy_or_ejected_endpoints_are_unavailable() -> None:
    ep = Endpoint("h", 1)
    ep.healthy = False
    assert not ep.available(0.0)
    ep.healthy = True
    ep.ejected_until = 10.0
    assert ep.ejected(9.9)
    assert not ep.available(9.9)
    assert ep.available(10.0)


def test_slow_start_ramps_linearly_from_a_floor() -> None:
    ep = Endpoint("h", 1, 10, slow_start=10.0)
    ep.recover(100.0)
    assert ep.slow_start_factor(100.0) == MIN_SLOW_START_FACTOR
    assert ep.effective_weight(105.0) == pytest.approx(5.0)
    assert ep.slow_start_factor(109.0) == pytest.approx(0.9)
    assert ep.slow_start_factor(110.0) == 1.0
    assert ep.recovered_at is None  # the ramp is over for good


def test_slow_start_disabled_ignores_recovery() -> None:
    ep = Endpoint("h", 1, 2)
    ep.recover(0.0)
    assert ep.effective_weight(0.0) == 2


def test_load_accounts_for_weight_and_inflight() -> None:
    light, heavy = Endpoint("a", 1, 1), Endpoint("b", 1, 4)
    light.inflight = heavy.inflight = 3
    assert light.load(0.0) == 4.0
    assert heavy.load(0.0) == 1.0


def test_status_snapshot() -> None:
    ep = Endpoint("h", 9)
    ep.ejected_until = 12.5
    status = ep.status(10.0)
    assert status["address"] == "h:9"
    assert status["ejected"] is True
    assert status["ejected_for"] == 2.5
    assert status["available"] is False
