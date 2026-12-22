# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.bench.wire.base import ProtocolError
from shardnet.bench.wire.line import LineCodec, LineParser


def test_request_uses_the_given_line() -> None:
    assert LineCodec("PING").request() == b"PING\n"
    assert LineCodec("PING").burst(2) == b"PING\nPING\n"


def test_request_defaults_to_size_bytes_including_newline() -> None:
    assert LineCodec(size=8).request() == b"rrrrrrr\n"


def test_request_must_be_one_line() -> None:
    with pytest.raises(ValueError, match="single line"):
        LineCodec("a\r\nb")


def test_replies_split_on_newlines_across_chunks() -> None:
    parser = LineCodec("x").new_parser()
    assert parser.feed(b"PO") == []
    assert parser.feed(b"NG\r\nPONG\nPO") == ["ok", "ok"]
    assert parser.feed(b"NG\n") == ["ok"]


def test_error_replies_are_classified() -> None:
    parser = LineParser()
    assert parser.feed(b"ERR no such key\n-ERR bad\nOK\n") == ["err", "err", "ok"]


def test_empty_lines_are_replies() -> None:
    assert LineParser().feed(b"\n\n") == ["ok", "ok"]


def test_overlong_partial_line_is_rejected() -> None:
    parser = LineParser(max_line=16)
    assert parser.feed(b"a" * 16) == []
    with pytest.raises(ProtocolError, match="longer than 16"):
        parser.feed(b"a")


def test_overlong_complete_line_is_rejected() -> None:
    parser = LineParser(max_line=4)
    with pytest.raises(ProtocolError):
        parser.feed(b"abcdefgh\n")
