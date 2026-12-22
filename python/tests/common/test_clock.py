# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import time

import pytest

from shardnet.common.clock import Deadline, monotonic_ms


def test_monotonic_ms_advances() -> None:
    a = monotonic_ms()
    time.sleep(0.01)
    assert monotonic_ms() >= a + 9


def test_infinite_deadline() -> None:
    d = Deadline(None)
    assert d.infinite
    assert d.remaining() is None
    assert not d.expired()
    assert repr(d) == "Deadline(inf)"


def test_finite_deadline_expires() -> None:
    d = Deadline(0.02)
    assert not d.infinite
    remaining = d.remaining()
    assert remaining is not None
    assert 0 < remaining <= 0.02
    assert "left" in repr(d)
    time.sleep(0.03)
    assert d.expired()
    assert d.remaining() == 0.0


def test_zero_and_negative() -> None:
    assert Deadline(0).expired()
    with pytest.raises(ValueError, match=">= 0"):
        Deadline(-1)
