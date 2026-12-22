# SPDX-License-Identifier: Apache-2.0
"""WebSocket message layer (RFC 6455), sans-IO.

:class:`WebSocketProtocol` sits on the frame codec and deals with what
spans frames: reassembling fragmented messages (bounded by
``max_message``), validating text as UTF-8 *incrementally* so a bad byte
fails the connection as soon as it arrives rather than after the whole
message, answering pings, and the close handshake. It produces
:class:`Message`, :class:`Ping`, :class:`Pong` and :class:`Close`
events and collects the bytes it wants sent in an outgoing buffer that
the I/O layer drains with :meth:`~WebSocketProtocol.data_to_send`.
"""

from __future__ import annotations

import codecs
import enum
import struct
from dataclasses import dataclass

from .ws_frames import (
    CloseCode,
    Frame,
    FrameDecoder,
    Opcode,
    WebSocketError,
    encode_frame,
)

__all__ = [
    "Close",
    "Message",
    "Ping",
    "Pong",
    "State",
    "WebSocketProtocol",
    "WsEvent",
]


@dataclass(frozen=True, slots=True)
class Message:
    """A complete message: ``str`` for text, ``bytes`` for binary."""

    data: str | bytes


@dataclass(frozen=True, slots=True)
class Ping:
    payload: bytes


@dataclass(frozen=True, slots=True)
class Pong:
    payload: bytes


@dataclass(frozen=True, slots=True)
class Close:
    """The peer's close frame (1005 if it carried no code)."""

    code: int
    reason: str


WsEvent = Message | Ping | Pong | Close


class State(enum.Enum):
    OPEN = "open"
    CLOSING = "closing"
    """We sent a close frame and wait for the peer's."""
    CLOSED = "closed"
    """Both close frames were exchanged (or the peer's was answered)."""


def _sendable(code: int) -> bool:
    return (
        code in (1000, 1001, 1002, 1003) or 1007 <= code <= 1014 or 3000 <= code <= 4999
    )


class WebSocketProtocol:
    """The state of one WebSocket connection, without any I/O."""

    def __init__(
        self,
        *,
        client: bool,
        max_message: int = 1 << 20,
        max_frame: int | None = None,
    ) -> None:
        self.client = client
        self.max_message = max_message
        self._decoder = FrameDecoder(
            expect_masked=not client,
            max_frame=max_message if max_frame is None else max_frame,
        )
        self.state = State.OPEN
        self.close_received: Close | None = None
        self.close_sent: Close | None = None
        self._outgoing = bytearray()
        self._opcode: Opcode | None = None
        self._parts: list[bytes] = []
        self._size = 0
        self._text = codecs.getincrementaldecoder("utf-8")("strict")
        self._chars: list[str] = []

    def data_to_send(self) -> bytes:
        """Take the bytes queued for the peer (frames, pongs, close echo)."""
        out = bytes(self._outgoing)
        self._outgoing.clear()
        return out

    # -- receiving ---------------------------------------------------

    def receive_data(self, data: bytes) -> list[WsEvent]:
        """Feed received bytes; return the events they completed.

        Raises :class:`WebSocketError`; the caller should then
        :meth:`fail` the connection with its code.
        """
        if self.close_received is not None:
            return []  # nothing may follow a close frame
        events: list[WsEvent] = []
        for frame in self._decoder.feed(data):
            event = self._frame(frame)
            if event is not None:
                events.append(event)
            if isinstance(event, Close):
                break
        return events

    def _frame(self, frame: Frame) -> WsEvent | None:
        opcode = frame.opcode
        if opcode is Opcode.PING:
            if self.state is State.OPEN:
                self._send(Opcode.PONG, frame.payload)
            return Ping(frame.payload)
        if opcode is Opcode.PONG:
            return Pong(frame.payload)
        if opcode is Opcode.CLOSE:
            return self._close_frame(frame.payload)
        if opcode is Opcode.CONTINUATION:
            if self._opcode is None:
                raise WebSocketError(
                    CloseCode.PROTOCOL_ERROR, "unexpected continuation"
                )
        elif self._opcode is not None:
            raise WebSocketError(
                CloseCode.PROTOCOL_ERROR, "new message inside a fragmented one"
            )
        else:
            self._opcode = opcode
        self._size += len(frame.payload)
        if self._size > self.max_message:
            raise WebSocketError(
                CloseCode.MESSAGE_TOO_BIG, f"message exceeds {self.max_message} bytes"
            )
        if self._opcode is Opcode.TEXT:
            try:
                self._chars.append(self._text.decode(frame.payload, final=frame.fin))
            except UnicodeDecodeError:
                raise WebSocketError(
                    CloseCode.INVALID_PAYLOAD, "invalid UTF-8 in text"
                ) from None
        else:
            self._parts.append(frame.payload)
        if not frame.fin:
            return None
        message: str | bytes
        message = (
            "".join(self._chars)
            if self._opcode is Opcode.TEXT
            else b"".join(self._parts)
        )
        self._opcode = None
        self._parts.clear()
        self._chars.clear()
        self._size = 0
        self._text.reset()
        return Message(message)

    def _close_frame(self, payload: bytes) -> Close:
        if len(payload) == 1:
            raise WebSocketError(CloseCode.PROTOCOL_ERROR, "one-byte close payload")
        if payload:
            (code,) = struct.unpack_from("!H", payload)
            if not _sendable(code):
                raise WebSocketError(
                    CloseCode.PROTOCOL_ERROR, f"invalid close code {code}"
                )
            try:
                reason = payload[2:].decode("utf-8")
            except UnicodeDecodeError:
                raise WebSocketError(
                    CloseCode.INVALID_PAYLOAD, "invalid UTF-8 in close reason"
                ) from None
        else:
            code, reason = CloseCode.NO_STATUS, ""
        close = Close(code, reason)
        self.close_received = close
        if self.state is State.OPEN:
            # Echo the code, as RFC 6455 5.5.1 suggests.
            echo = CloseCode.NORMAL if code == CloseCode.NO_STATUS else code
            self._send_close(echo, "")
        self.state = State.CLOSED
        return close

    # -- sending -----------------------------------------------------

    def send(self, data: str | bytes, *, fragment_size: int | None = None) -> None:
        """Queue a text (``str``) or binary (``bytes``) message."""
        self._require_open()
        opcode = Opcode.TEXT if isinstance(data, str) else Opcode.BINARY
        payload = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        if fragment_size is None or len(payload) <= fragment_size:
            self._send(opcode, payload)
            return
        if fragment_size <= 0:
            raise ValueError("fragment_size must be positive")
        for start in range(0, len(payload), fragment_size):
            piece = payload[start : start + fragment_size]
            last = start + fragment_size >= len(payload)
            self._send(opcode if start == 0 else Opcode.CONTINUATION, piece, fin=last)

    def ping(self, payload: bytes = b"") -> None:
        self._require_open()
        self._send(Opcode.PING, payload)

    def pong(self, payload: bytes = b"") -> None:
        self._require_open()
        self._send(Opcode.PONG, payload)

    def close(self, code: int = CloseCode.NORMAL, reason: str = "") -> None:
        """Start (or finish) the close handshake. A no-op once closing."""
        if self.close_sent is not None:
            return
        if not _sendable(code):
            raise ValueError(f"close code {code} may not be sent")
        self._send_close(code, reason)
        self.state = State.CLOSED if self.close_received is not None else State.CLOSING

    def fail(self, error: WebSocketError) -> None:
        """Queue a close frame for a protocol error; nothing else is sent."""
        if self.close_sent is None:
            self._send_close(error.code, error.reason[:100])
        self.state = State.CLOSED

    def _send_close(self, code: int, reason: str) -> None:
        encoded = reason.encode("utf-8")
        if len(encoded) > 123:
            raise ValueError("close reason exceeds 123 bytes")
        self._send(Opcode.CLOSE, struct.pack("!H", code) + encoded)
        self.close_sent = Close(code, reason)

    def _require_open(self) -> None:
        if self.state is not State.OPEN:
            raise ConnectionError("WebSocket is closing or closed")

    def _send(self, opcode: Opcode, payload: bytes, *, fin: bool = True) -> None:
        self._outgoing += encode_frame(opcode, payload, fin=fin, mask=self.client)
