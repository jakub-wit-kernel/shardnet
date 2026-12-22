# SPDX-License-Identifier: Apache-2.0
"""Chunk-boundary independence: however the bytes are split, the result is
the same. Also random garbage must fail with ParseError and nothing else.
"""

from __future__ import annotations

import contextlib
import random
from collections.abc import Iterator

import pytest

from shardnet.http.errors import ParseError
from shardnet.http.parser import (
    Data,
    EndOfMessage,
    Pending,
    RequestHead,
    RequestParser,
    ResponseHead,
    ResponseParser,
)

REQUESTS = [
    b"GET / HTTP/1.1\r\nHost: a\r\n\r\n",
    b"\r\nGET /x?y=1 HTTP/1.0\r\nConnection: keep-alive\r\n\r\n",
    b"POST /f HTTP/1.1\r\nHost: a\r\nContent-Length: 11\r\n\r\nhello world",
    (
        b"PUT /c HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n"
        b"4;ext=1\r\nwiki\r\n5\r\npedia\r\nE\r\n in\r\n\r\nchunks.\r\n"
        b"0\r\nX-Trailer: yes\r\n\r\n"
    ),
    b"DELETE /d HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n",
]

RESPONSES = [
    b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello",
    b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 204 No Content\r\n\r\n",
    (
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
        b"1a\r\nabcdefghijklmnopqrstuvwxyz\r\n0\r\n\r\n"
    ),
    b"HTTP/1.0 200 OK\r\n\r\nuntil the very end",
]

Summary = list[tuple[str, object]]


def splits(data: bytes, rng: random.Random) -> Iterator[bytes]:
    i = 0
    while i < len(data):
        step = rng.choice((1, 1, 2, 3, 7, 16, 64))
        yield data[i : i + step]
        i += step


def summarize_requests(pieces: Iterator[bytes]) -> Summary:
    """Feed ``pieces`` through one parser; summarize events, merging Data."""
    parser = RequestParser()
    out: Summary = []
    body = bytearray()
    for piece in pieces:
        parser.feed(piece)
        while True:
            ev = parser.next_event()
            if ev is Pending.NEED_DATA:
                break
            if ev is Pending.PAUSED:
                if not parser.keep_alive:
                    return out
                parser.start_next()
                continue
            if isinstance(ev, RequestHead):
                out.append(("head", (ev.method, ev.target, ev.headers.items())))
            elif isinstance(ev, Data):
                body += ev.data
            elif isinstance(ev, EndOfMessage):
                out.append(("body", bytes(body)))
                out.append(("end", ev.trailers.items()))
                body.clear()
    return out


def summarize_responses(pieces: Iterator[bytes]) -> Summary:
    parser = ResponseParser()
    out: Summary = []
    body = bytearray()
    for piece in pieces:
        parser.feed(piece)
        while True:
            ev = parser.next_event()
            if isinstance(ev, Pending):
                break
            if isinstance(ev, ResponseHead):
                out.append(("head", (ev.status, ev.headers.items())))
            elif isinstance(ev, Data):
                body += ev.data
    parser.feed_eof()
    ev = parser.next_event()
    out.append(("body", bytes(body)))
    out.append(("end", isinstance(ev, EndOfMessage)))
    return out


def test_pipelined_requests_split_anywhere() -> None:
    stream = b"".join(REQUESTS)
    expected = summarize_requests(iter([stream]))
    assert [kind for kind, _ in expected].count("head") == len(REQUESTS)
    for seed in range(200):
        rng = random.Random(seed)
        assert summarize_requests(splits(stream, rng)) == expected, seed


def test_requests_byte_by_byte() -> None:
    stream = b"".join(REQUESTS)
    one_by_one = (stream[i : i + 1] for i in range(len(stream)))
    assert summarize_requests(one_by_one) == summarize_requests(iter([stream]))


@pytest.mark.parametrize("raw", RESPONSES)
def test_responses_split_anywhere(raw: bytes) -> None:
    expected = summarize_responses(iter([raw]))
    for seed in range(100):
        assert summarize_responses(splits(raw, random.Random(seed))) == expected


BAD = [
    b"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n",
    b"GET / HTTP/1.1\r\nHost: a\r\nX: y\r\n z\r\n\r\n",
    b"POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n",
    b"GET / HTTP/2.0\r\nHost: a\r\n\r\n",
]


@pytest.mark.parametrize("raw", BAD)
def test_errors_do_not_depend_on_splitting(raw: bytes) -> None:
    def status(pieces: Iterator[bytes]) -> int:
        with pytest.raises(ParseError) as info:
            summarize_requests(pieces)
        return info.value.status

    expected = status(iter([raw]))
    for seed in range(50):
        assert status(splits(raw, random.Random(seed))) == expected


def test_random_garbage_only_raises_parse_error() -> None:
    rng = random.Random(1234)
    alphabet = b"GET HTTP/1.1\r\n:;0123456789abcdefxyz \t\x00\x80\xff-Content-Length"
    for _ in range(500):
        data = bytes(rng.choice(alphabet) for _ in range(rng.randint(1, 200)))
        parser = RequestParser()
        parser.feed(data)
        parser.feed_eof()
        try:
            while not isinstance(parser.next_event(), Pending):
                pass
        except ParseError:
            pass


def test_mutated_valid_requests_only_raise_parse_error() -> None:
    rng = random.Random(99)
    stream = b"".join(REQUESTS)
    for _ in range(500):
        data = bytearray(stream)
        for _ in range(rng.randint(1, 4)):
            data[rng.randrange(len(data))] = rng.randrange(256)
        with contextlib.suppress(ParseError):
            summarize_requests(splits(bytes(data), rng))
