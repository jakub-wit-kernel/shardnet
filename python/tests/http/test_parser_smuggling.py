# SPDX-License-Identifier: Apache-2.0
"""Request smuggling: every way to make two parsers disagree on framing."""

from __future__ import annotations

import pytest

from shardnet.http.errors import ParseError
from shardnet.http.parser import RequestHead

from .test_parser_request import body_of, parse


def status_of(raw: bytes) -> int:
    with pytest.raises(ParseError) as info:
        parse(raw)
    return info.value.status


@pytest.mark.parametrize(
    "fields",
    [
        b"Content-Length: 5\r\nTransfer-Encoding: chunked\r\n",
        b"Transfer-Encoding: chunked\r\nContent-Length: 5\r\n",
        b"Transfer-Encoding: chunked\r\nContent-Length: 0\r\n",
    ],
)
def test_content_length_with_transfer_encoding(fields: bytes) -> None:
    assert status_of(b"POST / HTTP/1.1\r\nHost: x\r\n" + fields + b"\r\n") == 400


@pytest.mark.parametrize(
    "fields",
    [
        b"Content-Length: 5\r\nContent-Length: 6\r\n",
        b"Content-Length: 5, 6\r\n",
        b"Content-Length: 5,\r\n",
        b"Content-Length: 5 5\r\n",
    ],
)
def test_conflicting_content_lengths(fields: bytes) -> None:
    assert status_of(b"POST / HTTP/1.1\r\nHost: x\r\n" + fields + b"\r\n") == 400


@pytest.mark.parametrize(
    "fields",
    [b"Content-Length: 3\r\nContent-Length: 3\r\n", b"Content-Length: 3, 3\r\n"],
)
def test_identical_content_lengths_collapse(fields: bytes) -> None:
    events = parse(b"POST / HTTP/1.1\r\nHost: x\r\n" + fields + b"\r\nabc")
    assert body_of(events) == b"abc"


@pytest.mark.parametrize(
    ("coding", "status"),
    [
        (b"gzip", 400),
        (b"chunked, gzip", 400),
        (b"chunked, chunked", 400),
        (b"", 400),
        (b",", 400),
        (b"gzip, chunked", 501),
        (b"identity, chunked", 501),
    ],
)
def test_transfer_codings(coding: bytes, status: int) -> None:
    raw = b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: " + coding + b"\r\n\r\n"
    assert status_of(raw) == status


def test_transfer_coding_names_are_case_insensitive() -> None:
    raw = b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding:  ChUnKeD \r\n\r\n"
    head = parse(raw + b"0\r\n\r\n")[0]
    assert isinstance(head, RequestHead)
    assert head.chunked


def test_split_transfer_encoding_fields_are_one_list() -> None:
    raw = (
        b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: gzip\r\n"
        b"Transfer-Encoding: chunked\r\n\r\n"
    )
    assert status_of(raw) == 501


def test_transfer_encoding_in_http10_is_rejected() -> None:
    raw = b"POST / HTTP/1.0\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n"
    assert status_of(raw) == 400


@pytest.mark.parametrize(
    "name", [b"Transfer-Encoding ", b" Transfer-Encoding", b"Content-Length\t"]
)
def test_disguised_framing_fields_are_rejected(name: bytes) -> None:
    raw = b"POST / HTTP/1.1\r\nHost: x\r\n" + name + b": chunked\r\n\r\n"
    assert status_of(raw) == 400


def test_lookalike_field_is_not_framing() -> None:
    # Transfer_Encoding is a legal, unrelated field name: the body is empty,
    # exactly as any other compliant parser on the path would decide.
    raw = b"POST / HTTP/1.1\r\nHost: x\r\nTransfer_Encoding: chunked\r\n\r\n"
    head = parse(raw)[0]
    assert isinstance(head, RequestHead)
    assert not head.chunked
    assert head.content_length is None


def test_vertical_tab_in_coding_is_rejected() -> None:
    raw = b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: \x0bchunked\r\n\r\n"
    assert status_of(raw) == 400


def test_chunk_size_overflow_is_rejected() -> None:
    raw = b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n"
    assert status_of(raw + b"1" + b"0" * 16 + b"\r\n") == 400
