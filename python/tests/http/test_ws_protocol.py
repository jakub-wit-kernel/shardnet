# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import struct

import pytest

from shardnet.http.ws_frames import FrameDecoder, Opcode, WebSocketError, encode_frame
from shardnet.http.ws_protocol import (
    Close,
    Message,
    Ping,
    Pong,
    State,
    WebSocketProtocol,
)


def frame(opcode: Opcode, payload: bytes = b"", *, fin: bool = True) -> bytes:
    """A frame as a client would send it (masked)."""
    return encode_frame(opcode, payload, fin=fin, mask=True)


def server(max_message: int = 1 << 20) -> WebSocketProtocol:
    return WebSocketProtocol(client=False, max_message=max_message)


def sent_frames(ws: WebSocketProtocol) -> list[tuple[Opcode, bytes]]:
    decoder = FrameDecoder(expect_masked=ws.client)
    return [(f.opcode, f.payload) for f in decoder.feed(ws.data_to_send())]


def code_of(ws: WebSocketProtocol, data: bytes) -> int:
    with pytest.raises(WebSocketError) as info:
        ws.receive_data(data)
    return info.value.code


def test_text_and_binary_messages() -> None:
    ws = server()
    events = ws.receive_data(
        frame(Opcode.TEXT, "hé".encode()) + frame(Opcode.BINARY, b"\x00")
    )
    assert events == [Message("hé"), Message(b"\x00")]


def test_fragmented_message_with_interleaved_ping() -> None:
    ws = server()
    data = (
        frame(Opcode.TEXT, b"Hel", fin=False)
        + frame(Opcode.PING, b"p")
        + frame(Opcode.CONTINUATION, b"l", fin=False)
        + frame(Opcode.CONTINUATION, b"o")
    )
    assert ws.receive_data(data) == [Ping(b"p"), Message("Hello")]
    assert sent_frames(ws) == [(Opcode.PONG, b"p")]


def test_utf8_split_across_fragments() -> None:
    ws = server()
    snowman = "☃".encode()
    data = frame(Opcode.TEXT, snowman[:1], fin=False) + frame(
        Opcode.CONTINUATION, snowman[1:]
    )
    assert ws.receive_data(data) == [Message("☃")]


def test_binary_fragments() -> None:
    ws = server()
    data = frame(Opcode.BINARY, b"ab", fin=False) + frame(Opcode.CONTINUATION, b"cd")
    assert ws.receive_data(data) == [Message(b"abcd")]


@pytest.mark.parametrize(
    "data",
    [
        frame(Opcode.TEXT, b"\xff"),
        frame(Opcode.TEXT, b"\xed\xa0\x80"),  # surrogate
        frame(Opcode.TEXT, b"\xe2\x98", fin=True),  # truncated sequence
        frame(Opcode.TEXT, b"ok", fin=False) + frame(Opcode.CONTINUATION, b"\xc0\xaf"),
    ],
)
def test_invalid_utf8_is_1007(data: bytes) -> None:
    assert code_of(server(), data) == 1007


def test_invalid_utf8_fails_before_the_message_ends() -> None:
    ws = server()
    assert code_of(ws, frame(Opcode.TEXT, b"\xff", fin=False)) == 1007


@pytest.mark.parametrize(
    "data",
    [
        frame(Opcode.CONTINUATION, b"x"),
        frame(Opcode.TEXT, b"a", fin=False) + frame(Opcode.TEXT, b"b"),
        frame(Opcode.BINARY, b"a", fin=False) + frame(Opcode.TEXT, b"b"),
    ],
)
def test_fragmentation_errors_are_1002(data: bytes) -> None:
    assert code_of(server(), data) == 1002


def test_message_size_limit_spans_fragments() -> None:
    ws = server(max_message=10)
    ws.receive_data(frame(Opcode.BINARY, b"x" * 6, fin=False))
    assert code_of(ws, frame(Opcode.CONTINUATION, b"x" * 5)) == 1009
    assert code_of(server(max_message=10), frame(Opcode.BINARY, b"x" * 11)) == 1009
    assert server(max_message=10).receive_data(frame(Opcode.BINARY, b"x" * 10))


def test_peer_close_is_echoed() -> None:
    ws = server()
    payload = struct.pack("!H", 1001) + "bye ☃".encode()
    events = ws.receive_data(frame(Opcode.CLOSE, payload) + frame(Opcode.TEXT, b"late"))
    assert events == [Close(1001, "bye ☃")]
    assert ws.state is State.CLOSED
    assert sent_frames(ws) == [(Opcode.CLOSE, struct.pack("!H", 1001))]
    assert ws.receive_data(frame(Opcode.TEXT, b"ignored")) == []


def test_empty_close_reports_1005_and_echoes_1000() -> None:
    ws = server()
    assert ws.receive_data(frame(Opcode.CLOSE)) == [Close(1005, "")]
    assert sent_frames(ws) == [(Opcode.CLOSE, struct.pack("!H", 1000))]


@pytest.mark.parametrize(
    ("payload", "code"),
    [
        (b"\x03", 1002),
        (struct.pack("!H", 999), 1002),
        (struct.pack("!H", 1004), 1002),
        (struct.pack("!H", 1005), 1002),
        (struct.pack("!H", 1006), 1002),
        (struct.pack("!H", 1015), 1002),
        (struct.pack("!H", 2999), 1002),
        (struct.pack("!H", 5000), 1002),
        (struct.pack("!H", 1000) + b"\xff", 1007),
    ],
)
def test_bad_close_frames(payload: bytes, code: int) -> None:
    assert code_of(server(), frame(Opcode.CLOSE, payload)) == code


@pytest.mark.parametrize("code", [1000, 1003, 1011, 1014, 3000, 4999])
def test_valid_close_codes(code: int) -> None:
    ws = server()
    assert ws.receive_data(frame(Opcode.CLOSE, struct.pack("!H", code))) == [
        Close(code, "")
    ]


def test_our_close_then_peer_reply() -> None:
    ws = server()
    ws.close(1000, "done")
    assert ws.state is State.CLOSING
    assert sent_frames(ws) == [(Opcode.CLOSE, struct.pack("!H", 1000) + b"done")]
    with pytest.raises(ConnectionError):
        ws.send("too late")
    events = ws.receive_data(frame(Opcode.CLOSE, struct.pack("!H", 1000)))
    assert events == [Close(1000, "")]
    assert ws.state is State.CLOSED
    assert ws.data_to_send() == b""  # no second close frame
    ws.close()  # idempotent


def test_close_argument_checks() -> None:
    with pytest.raises(ValueError, match="may not be sent"):
        server().close(1005)
    with pytest.raises(ValueError, match="123 bytes"):
        server().close(1000, "x" * 124)


def test_fail_queues_the_error_code() -> None:
    ws = server()
    ws.fail(WebSocketError(1009, "too big"))
    assert sent_frames(ws) == [(Opcode.CLOSE, struct.pack("!H", 1009) + b"too big")]
    assert ws.state is State.CLOSED


def test_client_masks_and_fragments() -> None:
    client = WebSocketProtocol(client=True)
    client.send("abcdefgh", fragment_size=3)
    client.ping(b"1")
    client.pong(b"2")
    frames = sent_frames(client)
    assert frames == [
        (Opcode.TEXT, b"abc"),
        (Opcode.CONTINUATION, b"def"),
        (Opcode.CONTINUATION, b"gh"),
        (Opcode.PING, b"1"),
        (Opcode.PONG, b"2"),
    ]
    with pytest.raises(ValueError, match="positive"):
        client.send(b"abc", fragment_size=0)


def test_client_receives_unmasked_and_pongs() -> None:
    client = WebSocketProtocol(client=True)
    events = client.receive_data(
        encode_frame(Opcode.PONG, b"x") + encode_frame(Opcode.TEXT, b"hi")
    )
    assert events == [Pong(b"x"), Message("hi")]
