# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import random
import struct

import pytest

from shardnet.mq.codec import (
    FLAG_ERROR,
    FLAG_RESPONSE,
    HEADER_SIZE,
    Frame,
    FrameDecoder,
    FrameError,
    encode_frame,
)


def sample_frames() -> list[Frame]:
    return [
        Frame(0, 1, 7, b"hello"),
        Frame(3, 0, 8, b""),
        Frame(1, 1, 9, bytes(range(256)) * 5, FLAG_RESPONSE),
        Frame(12, 0, 2**32 - 1, b"x", FLAG_RESPONSE | FLAG_ERROR),
    ]


def test_round_trip_single_frame() -> None:
    frame = Frame(1, 2, 42, b"payload")
    data = encode_frame(frame)
    assert len(data) == HEADER_SIZE + 7
    assert data[:2] == b"SN"
    assert FrameDecoder().feed(data) == [frame]


def test_flags() -> None:
    frame = Frame(1, 0, 1, b"", FLAG_RESPONSE | FLAG_ERROR)
    assert frame.is_response
    assert frame.is_error
    assert not Frame(1, 0, 1, b"").is_response


def test_many_frames_in_one_chunk() -> None:
    frames = sample_frames()
    data = b"".join(encode_frame(f) for f in frames)
    decoder = FrameDecoder()
    assert decoder.feed(data) == frames
    assert decoder.buffered == 0


def test_byte_at_a_time() -> None:
    frames = sample_frames()
    data = b"".join(encode_frame(f) for f in frames)
    decoder = FrameDecoder()
    out: list[Frame] = []
    for i in range(len(data)):
        out += decoder.feed(data[i : i + 1])
    assert out == frames


@pytest.mark.parametrize("seed", range(20))
def test_fuzz_split_feeding(seed: int) -> None:
    rng = random.Random(seed)
    frames = [
        Frame(
            rng.randrange(20),
            rng.randrange(3),
            rng.randrange(2**32),
            rng.randbytes(rng.randrange(300)),
            rng.choice([0, FLAG_RESPONSE]),
        )
        for _ in range(30)
    ]
    data = b"".join(encode_frame(f) for f in frames)
    decoder = FrameDecoder()
    out: list[Frame] = []
    pos = 0
    while pos < len(data):
        step = rng.randrange(1, 64)
        out += decoder.feed(memoryview(data)[pos : pos + step])
        pos += step
    assert out == frames
    assert decoder.buffered == 0


def test_partial_frame_stays_buffered() -> None:
    data = encode_frame(Frame(1, 0, 1, b"abcdef"))
    decoder = FrameDecoder()
    assert decoder.feed(data[:-2]) == []
    assert decoder.buffered == len(data) - 2
    assert len(decoder.feed(data[-2:])) == 1


def test_corrupt_payload_fails_crc() -> None:
    data = bytearray(encode_frame(Frame(1, 0, 5, b"important")))
    data[-1] ^= 0x01
    with pytest.raises(FrameError, match="CRC"):
        FrameDecoder().feed(bytes(data))


def test_corrupt_crc_field_fails() -> None:
    data = bytearray(encode_frame(Frame(1, 0, 5, b"important")))
    struct.pack_into(">I", data, 16, 0xDEADBEEF)
    with pytest.raises(FrameError, match="CRC"):
        FrameDecoder().feed(bytes(data))


def test_bad_magic_is_detected_from_the_header_alone() -> None:
    data = bytearray(encode_frame(Frame(1, 0, 5, b"x" * 100)))
    data[0] = 0
    with pytest.raises(FrameError, match="magic"):
        FrameDecoder().feed(bytes(data[:HEADER_SIZE]))


def test_unknown_frame_version() -> None:
    data = bytearray(encode_frame(Frame(1, 0, 5, b"")))
    data[2] = 9
    with pytest.raises(FrameError, match="version 9"):
        FrameDecoder().feed(bytes(data))


def test_oversized_frame_rejected_from_header() -> None:
    data = encode_frame(Frame(1, 0, 1, b"x" * 1000))
    decoder = FrameDecoder(max_frame_bytes=999)
    with pytest.raises(FrameError, match="exceeds"):
        decoder.feed(data[:HEADER_SIZE])
    assert decoder.buffered == 0


def test_frame_at_the_limit_is_accepted() -> None:
    frame = Frame(1, 0, 1, b"x" * 1000)
    assert FrameDecoder(max_frame_bytes=1000).feed(encode_frame(frame)) == [frame]


def test_encoder_refuses_oversized_payload() -> None:
    with pytest.raises(FrameError, match="limit"):
        encode_frame(Frame(1, 0, 1, b"x" * 11), max_frame_bytes=10)


def test_reserved_flags_rejected() -> None:
    data = bytearray(encode_frame(Frame(1, 0, 1, b"")))
    data[3] = 0x80
    with pytest.raises(FrameError, match="reserved"):
        FrameDecoder().feed(bytes(data))


def test_decoder_stays_failed_after_an_error() -> None:
    decoder = FrameDecoder()
    with pytest.raises(FrameError):
        decoder.feed(b"\x00" * HEADER_SIZE)
    good = encode_frame(Frame(1, 0, 1, b"ok"))
    with pytest.raises(FrameError, match="magic"):
        decoder.feed(good)


def test_invalid_limit() -> None:
    with pytest.raises(ValueError, match="positive"):
        FrameDecoder(max_frame_bytes=0)


@pytest.mark.parametrize("seed", range(10))
def test_fuzz_random_bytes_never_hang(seed: int) -> None:
    rng = random.Random(seed)
    decoder = FrameDecoder(max_frame_bytes=4096)
    try:
        for _ in range(50):
            decoder.feed(rng.randbytes(rng.randrange(1, 200)))
    except FrameError:
        return
    pytest.fail("random bytes decoded without a framing error")
