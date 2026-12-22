# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.http.dates import DateCache, format_http_date, parse_http_date

STAMP = 784111777  # Sun, 06 Nov 1994 08:49:37 GMT (RFC 9110's example)


def test_format_is_imf_fixdate() -> None:
    assert format_http_date(STAMP) == "Sun, 06 Nov 1994 08:49:37 GMT"


@pytest.mark.parametrize(
    "text",
    [
        "Sun, 06 Nov 1994 08:49:37 GMT",
        "Sunday, 06-Nov-94 08:49:37 GMT",
        "Sun Nov  6 08:49:37 1994",
        "  Sun, 06 Nov 1994 08:49:37 GMT ",
    ],
)
def test_parse_accepts_all_three_formats(text: str) -> None:
    assert parse_http_date(text) == STAMP


@pytest.mark.parametrize("text", ["", "yesterday", "Sun, 99 Nov 1994 08:49:37 GMT"])
def test_parse_rejects_garbage(text: str) -> None:
    assert parse_http_date(text) is None


def test_cache_recomputes_once_per_second() -> None:
    now = [STAMP + 0.1]
    cache = DateCache(lambda: now[0])
    first = cache.now()
    now[0] = STAMP + 0.9
    assert cache.now() is first
    now[0] = STAMP + 1.0
    assert cache.now() == "Sun, 06 Nov 1994 08:49:38 GMT"


def test_cache_uses_wall_clock_by_default() -> None:
    assert DateCache().now().endswith(" GMT")
