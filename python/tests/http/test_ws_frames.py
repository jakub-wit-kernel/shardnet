# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import random
import struct

import pytest

from shardnet.http.ws_frames import (
    CloseCode,
    Frame,
    FrameDecoder,
    Opcode,
    WebSocketError,
    apply_mask,
    encode_frame,
)


def decode(
    raw: bytes, *, masked: bool = False, max_frame: int = 1 << 20
) -> list[Frame]:
    return FrameDecoder(expect_masked=masked, max_frame=max_frame).feed(raw)


def error_code(raw: bytes, *, masked: bool = False, max_frame: int = 1 << 20) -> int:
    with pytest.raises(WebSocketError) as info:
        decode(raw, masked=masked, max_frame=max_frame)
    return info.value.code


def test_rfc_examples() -> None:
    # RFC 6455 5.7: unmasked and masked "Hello".
    assert decode(b"\x81\x05\x48\x65\x6c\x6c\x6f") == [Frame(Opcode.TEXT, b"Hello")]
    masked = b"\x81\x85\x37\xfa\x21\x3d\x7f\x9f\x4d\x51\x58"
    assert decode(masked, masked=True) == [Frame(Opcode.TEXT, b"Hello")]
    # A fragmented unmasked text message.
    frames = decode(b"\x01\x03\x48\x65\x6c\x80\x02\x6c\x6f")
    assert frames == [
        Frame(Opcode.TEXT, b"Hel", fin=False),
        Frame(Opcode.CONTINUATION, b"lo"),
    ]
    # Unmasked ping with a body.
    assert decode(b"\x89\x05Hello") == [Frame(Opcode.PING, b"Hello")]


@pytest.mark.parametrize("size", [0, 1, 125, 126, 65535, 65536, 200_000])
@pytest.mark.parametrize("mask", [False, True])
def test_round_trip_all_length_forms(size: int, mask: bool) -> None:
    payload = random.Random(size).randbytes(size)
    raw = encode_frame(Opcode.BINARY, payload, mask=mask)
    header = 2 + (0 if size < 126 else 2 if size < 65536 else 8) + (4 if mask else 0)
    assert len(raw) == header + size
    assert decode(raw, masked=mask) == [Frame(Opcode.BINARY, payload)]


def test_masking_changes_the_bytes_and_key_varies() -> None:
    a = encode_frame(Opcode.TEXT, b"secret", mask=True)
    b = encode_frame(Opcode.TEXT, b"secret", mask=True)
    assert b"secret" not in a
    assert a[2:6] != b[2:6]


def test_apply_mask_is_an_involution() -> None:
    data = bytes(range(256)) * 3 + b"xyz"
    key = b"\x01\x02\x03\x04"
    assert apply_mask(apply_mask(data, key), key) == data
    assert apply_mask(b"", key) == b""


def test_byte_by_byte_feeding() -> None:
    raw = b"".join(
        encode_frame(op, payload, mask=True)
        for op, payload in [
            (Opcode.TEXT, b"a" * 300),
            (Opcode.PING, b"p"),
            (Opcode.BINARY, b"b" * 70000),
        ]
    )
    decoder = FrameDecoder(expect_masked=True)
    frames: list[Frame] = []
    for i in range(len(raw)):
        frames.extend(decoder.feed(raw[i : i + 1]))
    assert [(f.opcode, len(f.payload)) for f in frames] == [
        (Opcode.TEXT, 300),
        (Opcode.PING, 1),
        (Opcode.BINARY, 70000),
    ]
    assert decoder.buffered == 0


def test_masking_direction_is_enforced() -> None:
    assert error_code(encode_frame(Opcode.TEXT, b"x"), masked=True) == 1002
    assert error_code(encode_frame(Opcode.TEXT, b"x", mask=True)) == 1002


@pytest.mark.parametrize(
    "raw",
    [
        b"\xc1\x00",  # RSV1
        b"\xa1\x00",  # RSV2
        b"\x91\x00",  # RSV3
        b"\x83\x00",  # reserved data opcode
        b"\x8b\x00",  # reserved control opcode
        b"\x09\x00",  # fragmented ping
        b"\x89\x7e\x00\x7e" + b"x" * 126,  # control frame over 125 bytes
        b"\x82\x7e\x00\x05hello",  # 16-bit length for a small payload
        b"\x82\x7f" + struct.pack("!Q", 100) + b"x" * 100,  # 64-bit for small
        b"\x82\x7f" + struct.pack("!Q", 1 << 63),  # top bit set
    ],
)
def test_protocol_errors(raw: bytes) -> None:
    assert error_code(raw) == CloseCode.PROTOCOL_ERROR


def test_oversized_frame_fails_from_the_header() -> None:
    header = b"\x82\x7f" + struct.pack("!Q", 1 << 40)
    assert error_code(header, max_frame=1024) == CloseCode.MESSAGE_TOO_BIG
    at_limit = encode_frame(Opcode.BINARY, b"x" * 1024)
    assert len(decode(at_limit, max_frame=1024)) == 1


def test_encoder_refuses_bad_control_frames() -> None:
    with pytest.raises(ValueError, match="control"):
        encode_frame(Opcode.PING, b"x" * 126)
    with pytest.raises(ValueError, match="control"):
        encode_frame(Opcode.CLOSE, b"", fin=False)


def test_opcode_classes() -> None:
    assert Opcode.CLOSE.is_control
    assert not Opcode.CONTINUATION.is_control
    assert str(WebSocketError(1007, "bad utf-8")) == "1007 bad utf-8"
