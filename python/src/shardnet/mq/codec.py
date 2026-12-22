# SPDX-License-Identifier: Apache-2.0
"""Sans-IO framing: length-prefixed binary frames with a checksummed payload.

Every request and response travels as one frame::

    offset  size  field
         0     2  magic          0x534E ("SN")
         2     1  version        frame format version (1)
         3     1  flags          bit 0: response, bit 1: error response
         4     2  api_key        which API (see messages.ApiKey)
         6     2  api_version    version of that API's payload schema
         8     4  request_id     echoed in the response for correlation
        12     4  length         payload length in bytes
        16     4  crc32          zlib CRC-32 of the payload
        20     n  payload

All integers are big-endian. The codec does no I/O: :class:`FrameDecoder`
is fed whatever bytes arrived and returns the complete frames, keeping
any partial frame buffered, so it works the same whether bytes arrive
one at a time or many frames at once.
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass

from shardnet.common.errors import ProtocolError

__all__ = [
    "DEFAULT_MAX_FRAME_BYTES",
    "FLAG_ERROR",
    "FLAG_RESPONSE",
    "FRAME_VERSION",
    "HEADER_SIZE",
    "MAGIC",
    "Frame",
    "FrameDecoder",
    "FrameError",
    "encode_frame",
]

MAGIC = 0x534E
FRAME_VERSION = 1
HEADER = struct.Struct(">HBBHHIII")
HEADER_SIZE = HEADER.size

FLAG_RESPONSE = 0x01
FLAG_ERROR = 0x02
_KNOWN_FLAGS = FLAG_RESPONSE | FLAG_ERROR

DEFAULT_MAX_FRAME_BYTES = 8 * 1024 * 1024


class FrameError(ProtocolError):
    """The byte stream is not a valid sequence of frames.

    Framing errors are not recoverable: once the stream is out of sync
    the connection must be closed.
    """


@dataclass(frozen=True, slots=True)
class Frame:
    """One decoded frame. ``payload`` is the raw message body."""

    api_key: int
    api_version: int
    request_id: int
    payload: bytes
    flags: int = 0

    @property
    def is_response(self) -> bool:
        return bool(self.flags & FLAG_RESPONSE)

    @property
    def is_error(self) -> bool:
        return bool(self.flags & FLAG_ERROR)


def encode_frame(frame: Frame, max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES) -> bytes:
    """Header plus payload, ready to write to a socket.

    Refusing to encode an oversized frame here gives the sender a clear
    error instead of a peer that drops the connection.
    """
    payload = frame.payload
    if len(payload) > max_frame_bytes:
        raise FrameError(
            f"payload of {len(payload)} bytes exceeds the {max_frame_bytes} byte limit"
        )
    header = HEADER.pack(
        MAGIC,
        FRAME_VERSION,
        frame.flags,
        frame.api_key,
        frame.api_version,
        frame.request_id,
        len(payload),
        zlib.crc32(payload),
    )
    return header + payload


class FrameDecoder:
    """Incremental frame decoder.

    Call :meth:`feed` with each chunk read from the transport; it returns
    every frame completed by that chunk, in order.

    The declared length is checked against ``max_frame_bytes`` as soon as
    the header is in, before any of the payload is buffered, so a peer
    cannot make the decoder hold more than one maximum-size frame plus
    the chunk being fed. After a :class:`FrameError` the decoder stays
    failed: the stream position is lost and every later call raises.
    """

    def __init__(self, max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES) -> None:
        if max_frame_bytes <= 0:
            raise ValueError("max_frame_bytes must be positive")
        self.max_frame_bytes = max_frame_bytes
        self._buf = bytearray()
        self._error: FrameError | None = None

    @property
    def buffered(self) -> int:
        """Bytes held for a frame that is not complete yet."""
        return len(self._buf)

    def feed(self, data: bytes | bytearray | memoryview) -> list[Frame]:
        if self._error is not None:
            raise self._error
        try:
            return self._feed(data)
        except FrameError as e:
            self._error = e
            self._buf.clear()
            raise

    def _feed(self, data: bytes | bytearray | memoryview) -> list[Frame]:
        self._buf += data
        frames: list[Frame] = []
        pos = 0
        buf = self._buf
        while len(buf) - pos >= HEADER_SIZE:
            magic, version, flags, api_key, api_version, rid, length, crc = (
                HEADER.unpack_from(buf, pos)
            )
            if magic != MAGIC:
                raise FrameError(f"bad magic 0x{magic:04x}")
            if version != FRAME_VERSION:
                raise FrameError(f"unsupported frame version {version}")
            if flags & ~_KNOWN_FLAGS:
                raise FrameError(f"reserved flag bits set: 0x{flags:02x}")
            if length > self.max_frame_bytes:
                raise FrameError(
                    f"frame of {length} bytes exceeds the "
                    f"{self.max_frame_bytes} byte limit"
                )
            end = pos + HEADER_SIZE + length
            if len(buf) < end:
                break
            payload = bytes(buf[pos + HEADER_SIZE : end])
            if zlib.crc32(payload) != crc:
                raise FrameError(f"payload CRC mismatch in request {rid}")
            frames.append(Frame(api_key, api_version, rid, payload, flags))
            pos = end
        if pos:
            del buf[:pos]
        return frames
