# SPDX-License-Identifier: Apache-2.0
"""WebSocket frame codec (RFC 6455 section 5), sans-IO.

:class:`FrameDecoder` turns bytes into :class:`Frame` objects and
enforces every rule that can be checked on a single frame: reserved bits
(no extensions are negotiated, so they must be zero), known opcodes,
control frames that are short and unfragmented, minimal length
encodings, the masking direction (clients must mask, servers must not)
and a maximum frame size checked from the header, before the payload is
buffered. Violations raise :class:`WebSocketError` carrying the close
code to send.

:func:`encode_frame` is the inverse; clients pass ``mask=True`` and get
a fresh random masking key per frame.
"""

from __future__ import annotations

import enum
import os
import struct
from dataclasses import dataclass

from shardnet.common.errors import ProtocolError

__all__ = [
    "CloseCode",
    "Frame",
    "FrameDecoder",
    "Opcode",
    "WebSocketError",
    "apply_mask",
    "encode_frame",
]


class Opcode(enum.IntEnum):
    CONTINUATION = 0x0
    TEXT = 0x1
    BINARY = 0x2
    CLOSE = 0x8
    PING = 0x9
    PONG = 0xA

    @property
    def is_control(self) -> bool:
        return self >= 0x8


class CloseCode(enum.IntEnum):
    NORMAL = 1000
    GOING_AWAY = 1001
    PROTOCOL_ERROR = 1002
    UNSUPPORTED_DATA = 1003
    NO_STATUS = 1005
    """Never sent: reported when a close frame carried no code."""
    ABNORMAL = 1006
    """Never sent: reported when the connection dropped without a close."""
    INVALID_PAYLOAD = 1007
    POLICY_VIOLATION = 1008
    MESSAGE_TOO_BIG = 1009
    MANDATORY_EXTENSION = 1010
    INTERNAL_ERROR = 1011


class WebSocketError(ProtocolError):
    """A protocol violation; ``code`` is the close code to answer with."""

    def __init__(self, code: int, reason: str) -> None:
        super().__init__(f"{code} {reason}")
        self.code = code
        self.reason = reason


@dataclass(frozen=True, slots=True)
class Frame:
    opcode: Opcode
    payload: bytes
    fin: bool = True


def apply_mask(data: bytes, key: bytes) -> bytes:
    """XOR ``data`` with the 4-byte ``key`` (masking and unmasking alike).

    Done as one big-integer XOR, which is far faster in CPython than a
    per-byte loop.
    """
    if not data:
        return data
    repeated = (key * (len(data) // 4 + 1))[: len(data)]
    value = int.from_bytes(data, "big") ^ int.from_bytes(repeated, "big")
    return value.to_bytes(len(data), "big")


def encode_frame(
    opcode: Opcode, payload: bytes = b"", *, fin: bool = True, mask: bool = False
) -> bytes:
    """One frame on the wire. ``mask`` is True for frames a client sends."""
    if opcode.is_control and (len(payload) > 125 or not fin):
        raise ValueError("control frames must be final and at most 125 bytes")
    first = (0x80 if fin else 0) | opcode
    mask_bit = 0x80 if mask else 0
    length = len(payload)
    if length < 126:
        header = struct.pack("!BB", first, mask_bit | length)
    elif length < 1 << 16:
        header = struct.pack("!BBH", first, mask_bit | 126, length)
    else:
        header = struct.pack("!BBQ", first, mask_bit | 127, length)
    if not mask:
        return header + payload
    key = os.urandom(4)
    return header + key + apply_mask(payload, key)


class FrameDecoder:
    """Parses frames from a byte stream, validating each one.

    ``expect_masked`` is True on the server (clients must mask) and False
    on the client (servers must not).
    """

    def __init__(self, *, expect_masked: bool, max_frame: int = 1 << 20) -> None:
        self.expect_masked = expect_masked
        self.max_frame = max_frame
        self._buf = bytearray()

    @property
    def buffered(self) -> int:
        return len(self._buf)

    def feed(self, data: bytes) -> list[Frame]:
        """Add bytes; return every frame they completed."""
        self._buf += data
        frames: list[Frame] = []
        while (frame := self._next()) is not None:
            frames.append(frame)
        return frames

    def _next(self) -> Frame | None:
        buf = self._buf
        if len(buf) < 2:
            return None
        first, second = buf[0], buf[1]
        if first & 0x70:
            raise WebSocketError(CloseCode.PROTOCOL_ERROR, "reserved bits set")
        try:
            opcode = Opcode(first & 0x0F)
        except ValueError:
            raise WebSocketError(
                CloseCode.PROTOCOL_ERROR, f"unknown opcode {first & 0x0F:#x}"
            ) from None
        fin = bool(first & 0x80)
        masked = bool(second & 0x80)
        if masked != self.expect_masked:
            expected = "masked" if self.expect_masked else "unmasked"
            raise WebSocketError(CloseCode.PROTOCOL_ERROR, f"frames must be {expected}")
        length = second & 0x7F
        offset = 2
        if opcode.is_control and (not fin or length > 125):
            raise WebSocketError(
                CloseCode.PROTOCOL_ERROR, "fragmented or oversized control frame"
            )
        if length == 126:
            if len(buf) < 4:
                return None
            (length,) = struct.unpack_from("!H", buf, 2)
            offset = 4
            if length < 126:
                raise WebSocketError(CloseCode.PROTOCOL_ERROR, "non-minimal length")
        elif length == 127:
            if len(buf) < 10:
                return None
            (length,) = struct.unpack_from("!Q", buf, 2)
            offset = 10
            if length >> 63:
                raise WebSocketError(
                    CloseCode.PROTOCOL_ERROR, "length has its top bit set"
                )
            if length < 1 << 16:
                raise WebSocketError(CloseCode.PROTOCOL_ERROR, "non-minimal length")
        if length > self.max_frame:
            raise WebSocketError(
                CloseCode.MESSAGE_TOO_BIG, f"frame exceeds {self.max_frame} bytes"
            )
        key_end = offset + (4 if masked else 0)
        end = key_end + length
        if len(buf) < end:
            return None
        payload = bytes(buf[key_end:end])
        if masked:
            payload = apply_mask(payload, bytes(buf[offset:key_end]))
        del buf[:end]
        return Frame(opcode, payload, fin)
