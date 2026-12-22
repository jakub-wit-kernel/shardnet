# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.bench.wire.base import Codec, ProtocolError, ReplyParser
from shardnet.bench.wire.echo import EchoCodec


def test_request_is_size_bytes_of_r() -> None:
    codec = EchoCodec(64)
    assert codec.request() == b"r" * 64
    assert codec.burst(3) == b"r" * 192


def test_replies_are_delimited_by_length() -> None:
    parser = EchoCodec(10).new_parser()
    assert parser.feed(b"r" * 4) == []
    assert parser.feed(b"r" * 6) == ["ok"]
    assert parser.feed(b"r" * 25) == ["ok", "ok"]
    assert parser.feed(b"r" * 5) == ["ok"]
    assert parser.eof() == []
    assert not parser.close_after


def test_corrupted_echo_is_a_protocol_error() -> None:
    parser = EchoCodec(8).new_parser()
    with pytest.raises(ProtocolError, match="does not match"):
        parser.feed(b"rrrxrrrr")


def test_size_must_be_positive() -> None:
    with pytest.raises(ValueError, match="size"):
        EchoCodec(0)


def test_default_burst_joins_requests() -> None:
    class Counter(Codec):
        def __init__(self) -> None:
            self.n = 0

        def request(self) -> bytes:
            self.n += 1
            return str(self.n).encode()

        def new_parser(self) -> ReplyParser:
            raise NotImplementedError

    codec = Counter()
    assert codec.burst(1) == b"1"
    assert codec.burst(3) == b"234"
