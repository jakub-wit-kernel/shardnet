# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import random
from collections.abc import AsyncIterator

import pytest

from shardnet.http.errors import HttpError
from shardnet.http.message import Request, Response
from shardnet.http.multipart import (
    MultipartLimits,
    MultipartParser,
    Part,
    boundary_of,
    parse_multipart,
)

from .helpers import serve

BOUNDARY = "----shardnetBoundary7MA4YWxk"
CT = f"multipart/form-data; boundary={BOUNDARY}"


def build(*parts: tuple[str, str | None, bytes], preamble: bytes = b"") -> bytes:
    out = bytearray(preamble)
    for name, filename, data in parts:
        out += b"--" + BOUNDARY.encode() + b"\r\n"
        disposition = f'form-data; name="{name}"'
        if filename is not None:
            disposition += f'; filename="{filename}"'
        out += f"Content-Disposition: {disposition}\r\n".encode()
        if filename is not None:
            out += b"Content-Type: application/octet-stream\r\n"
        out += b"\r\n" + data + b"\r\n"
    out += b"--" + BOUNDARY.encode() + b"--\r\nepilogue is ignored"
    return bytes(out)


SAMPLE = build(
    ("title", None, "café".encode()),
    ("tags", None, b"a"),
    ("tags", None, b"b"),
    ("upload", "résumé.bin", b"\x00\r\n--not-the-boundary\r\n" * 50),
    ("empty", None, b""),
    preamble=b"This is the preamble.\r\n",
)


def parse_all(raw: bytes, pieces: list[bytes] | None = None) -> list[Part]:
    parser = MultipartParser(BOUNDARY)
    parts: list[Part] = []
    for piece in pieces if pieces is not None else [raw]:
        parts.extend(parser.feed(piece))
    parser.close()
    return parts


def test_parts_are_split() -> None:
    parts = parse_all(SAMPLE)
    assert [p.name for p in parts] == ["title", "tags", "tags", "upload", "empty"]
    assert parts[0].text() == "café"
    upload = parts[3]
    assert upload.is_file
    assert upload.filename == "résumé.bin"
    assert upload.content_type == "application/octet-stream"
    assert upload.data == b"\x00\r\n--not-the-boundary\r\n" * 50
    assert parts[4].data == b""


def test_any_split_gives_the_same_parts() -> None:
    expected = [(p.name, p.data) for p in parse_all(SAMPLE)]
    for seed in range(100):
        rng = random.Random(seed)
        pieces, i = [], 0
        while i < len(SAMPLE):
            step = rng.randint(1, 40)
            pieces.append(SAMPLE[i : i + step])
            i += step
        assert [(p.name, p.data) for p in parse_all(SAMPLE, pieces)] == expected


def test_whitespace_after_delimiter_is_allowed() -> None:
    raw = SAMPLE.replace(f"--{BOUNDARY}\r\n".encode(), f"--{BOUNDARY} \t\r\n".encode())
    assert len(parse_all(raw)) == 5


def test_text_charset_from_part_header() -> None:
    raw = (
        (
            f"--{BOUNDARY}\r\nContent-Disposition: form-data; name=n\r\n"
            f"Content-Type: text/plain; charset=latin-1\r\n\r\n"
        ).encode()
        + b"\xe9\r\n"
        + f"--{BOUNDARY}--".encode()
    )
    (part,) = parse_all(raw)
    assert part.text() == "é"


@pytest.mark.parametrize(
    "raw",
    [
        build(("a", None, b"1")).replace(f"--{BOUNDARY}--".encode(), b""),
        f"--{BOUNDARY}\r\n\r\ndata\r\n--{BOUNDARY}--".encode(),
        f"--{BOUNDARY}\r\nContent-Disposition: attachment\r\n\r\nx".encode(),
        f"--{BOUNDARY}\r\nNoColon\r\n\r\nx\r\n--{BOUNDARY}--".encode(),
        f"--{BOUNDARY}junk\r\n".encode(),
        b"x" * 9000,
    ],
)
def test_malformed_bodies_are_400(raw: bytes) -> None:
    with pytest.raises(HttpError) as info:
        parse_all(raw)
    assert info.value.status == 400


def test_bad_text_is_400() -> None:
    (part,) = parse_all(build(("t", None, b"\xff")))
    with pytest.raises(HttpError) as info:
        part.text()
    assert info.value.status == 400


@pytest.mark.parametrize(
    ("limits", "raw"),
    [
        (
            MultipartLimits(max_parts=2),
            build(("a", None, b""), ("b", None, b""), ("c", None, b"")),
        ),
        (MultipartLimits(max_field_size=10), build(("a", None, b"x" * 11))),
        (MultipartLimits(max_file_size=10), build(("f", "f.bin", b"x" * 11))),
        (
            MultipartLimits(max_header_bytes=64),
            f"--{BOUNDARY}\r\nX-Long: {'v' * 100}\r\n".encode(),
        ),
    ],
)
def test_limits_are_413(limits: MultipartLimits, raw: bytes) -> None:
    parser = MultipartParser(BOUNDARY, limits)
    with pytest.raises(HttpError) as info:
        parser.feed(raw)
    assert info.value.status == 413


def test_limits_at_the_edge_pass() -> None:
    parser = MultipartParser(BOUNDARY, MultipartLimits(max_field_size=10, max_parts=1))
    (part,) = parser.feed(build(("a", None, b"x" * 10)))
    assert part.data == b"x" * 10


@pytest.mark.parametrize(
    ("content_type", "status"),
    [
        ("text/plain", 415),
        ("multipart/form-data", 400),
        ("multipart/form-data; boundary=" + "b" * 71, 400),
        ("multipart/form-data; boundary=bad\x00", 400),
    ],
)
def test_bad_boundaries(content_type: str, status: int) -> None:
    with pytest.raises(HttpError) as info:
        boundary_of(content_type)
    assert info.value.status == status


def test_quoted_boundary() -> None:
    assert boundary_of('multipart/form-data; boundary="a b:c"') == "a b:c"


async def test_parse_multipart_from_chunks() -> None:
    async def chunks() -> AsyncIterator[bytes]:
        for i in range(0, len(SAMPLE), 7):
            yield SAMPLE[i : i + 7]

    form = await parse_multipart(chunks(), CT)
    assert form.fields.getall("tags") == ["a", "b"]
    assert form.fields["title"] == "café"
    assert form.files["upload"].filename == "résumé.bin"


async def test_upload_over_http() -> None:
    async def handler(request: Request) -> Response:
        form = await request.multipart()
        upload = form.files["upload"]
        return Response(f"{form.fields['title']} {len(upload.data)}")

    async with serve(handler) as (_server, client):
        r = await client.request(
            b"POST /up HTTP/1.1\r\nHost: t\r\nContent-Type: "
            + CT.encode()
            + b"\r\nContent-Length: %d\r\n\r\n" % len(SAMPLE)
            + SAMPLE
        )
        assert r.body == "café 1150".encode()
        r = await client.request(
            b"POST /up HTTP/1.1\r\nHost: t\r\nContent-Type: text/plain\r\n"
            b"Content-Length: 1\r\n\r\nx"
        )
        assert r.status == 415
