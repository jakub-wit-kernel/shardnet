# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.common.units import (
    format_duration,
    format_size,
    parse_duration,
    parse_size,
)


@pytest.mark.parametrize(
    ("text", "want"),
    [
        ("0", 0),
        ("512", 512),
        ("64KiB", 65536),
        ("64 kib", 65536),
        ("1.5MiB", 1572864),
        ("2MB", 2_000_000),
        ("1G", 10**9),
        ("1TiB", 1024**4),
        (4096, 4096),
    ],
)
def test_parse_size(text: str | int, want: int) -> None:
    assert parse_size(text) == want


@pytest.mark.parametrize("bad", ["", "abc", "1.5", "10XB", "-1", "1.0001KiB"])
def test_parse_size_rejects(bad: str) -> None:
    with pytest.raises(ValueError):  # noqa: PT011 - several messages
        parse_size(bad)


def test_parse_size_rejects_negative_and_bool() -> None:
    with pytest.raises(ValueError, match=">= 0"):
        parse_size(-5)
    with pytest.raises(ValueError, match="boolean"):
        parse_size(True)


@pytest.mark.parametrize(
    ("text", "want"),
    [
        ("1", 1.0),
        ("0.25", 0.25),
        ("250ms", 0.25),
        ("1m30s", 90.0),
        ("2h", 7200.0),
        ("1d", 86400.0),
        ("10us", 1e-5),
        ("5µs", 5e-6),
        ("100ns", 1e-7),
        (3, 3.0),
        (0.5, 0.5),
    ],
)
def test_parse_duration(text: str | float, want: float) -> None:
    assert parse_duration(text) == pytest.approx(want)


@pytest.mark.parametrize("bad", ["", "  ", "5x", "1m30", "ms", "-1", "1s junk"])
def test_parse_duration_rejects(bad: str) -> None:
    with pytest.raises(ValueError):  # noqa: PT011 - several messages
        parse_duration(bad)


def test_parse_duration_rejects_negative_number_and_bool() -> None:
    with pytest.raises(ValueError, match=">= 0"):
        parse_duration(-1.0)
    with pytest.raises(ValueError, match="boolean"):
        parse_duration(False)


@pytest.mark.parametrize(
    ("n", "want"),
    [
        (0, "0B"),
        (1023, "1023B"),
        (1024, "1KiB"),
        (1536, "1.5KiB"),
        (5 * 1024**3, "5GiB"),
        (-2048, "-2KiB"),
    ],
)
def test_format_size(n: int, want: str) -> None:
    assert format_size(n) == want


@pytest.mark.parametrize(
    ("s", "want"),
    [
        (0, "0s"),
        (2.5e-7, "250ns"),
        (0.00025, "250us"),
        (0.25, "250ms"),
        (1.5, "1.5s"),
        (90, "1m30s"),
        (3600, "1h"),
        (90061, "1d1h1m1s"),
        (-0.5, "-500ms"),
    ],
)
def test_format_duration(s: float, want: str) -> None:
    assert format_duration(s) == want
