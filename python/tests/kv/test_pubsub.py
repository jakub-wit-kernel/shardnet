# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.kv.config import KVConfig, OutputLimit, parse_memory, parse_output_limits
from shardnet.kv.registry import NO_REPLY
from shardnet.kv.resp import Push, ReplyError, encode

from .conftest import Harness
from .netutil import eventually, raw_client, running_server


def test_subscribe_confirms_each_channel(h: Harness) -> None:
    assert h("SUBSCRIBE", "a", "b") is NO_REPLY
    assert h.pushed == [Push([b"subscribe", b"a", 1]), Push([b"subscribe", b"b", 2])]
    assert h.session.channels == {b"a", b"b"}


def test_publish_reaches_channel_and_pattern_subscribers(h: Harness) -> None:
    publisher = h.new_session()
    h("SUBSCRIBE", "news.tech")
    h("PSUBSCRIBE", "news.*")
    h.pushed.clear()
    assert h("PUBLISH", "news.tech", "hello", session=publisher) == 2
    assert h.pushed == [
        Push([b"message", b"news.tech", b"hello"]),
        Push([b"pmessage", b"news.*", b"news.tech", b"hello"]),
    ]
    assert h("PUBLISH", "other", "x", session=publisher) == 0


def test_unsubscribe_variants(h: Harness) -> None:
    h("SUBSCRIBE", "a", "b")
    h("PSUBSCRIBE", "p*")
    h.pushed.clear()
    h("UNSUBSCRIBE", "a")
    assert h.pushed == [Push([b"unsubscribe", b"a", 2])]
    h.pushed.clear()
    h("UNSUBSCRIBE")
    assert h.pushed == [Push([b"unsubscribe", b"b", 1])]
    h.pushed.clear()
    h("PUNSUBSCRIBE")
    assert h.pushed == [Push([b"punsubscribe", b"p*", 0])]
    h.pushed.clear()
    h("UNSUBSCRIBE")
    assert h.pushed == [Push([b"unsubscribe", None, 0])]


def test_resp2_subscribed_mode_restricts_commands(h: Harness) -> None:
    h("SUBSCRIBE", "a")
    assert h.err("GET", "k") == (
        "ERR Can't execute 'get': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / "
        "QUIT / RESET are allowed in this context"
    )
    assert h("PING") == [b"pong", b""]
    assert h("PING", "x") == [b"pong", b"x"]
    h("UNSUBSCRIBE")
    assert h("GET", "k") is None


def test_resp3_clients_may_run_any_command_while_subscribed(h: Harness) -> None:
    h.session.protocol = 3
    h("SUBSCRIBE", "a")
    assert h("SET", "k", "v") == b"OK"
    assert h("PING") == b"PONG"


def test_pushes_encode_per_protocol() -> None:
    message = Push([b"message", b"c", b"m"])
    assert encode(message, 2).startswith(b"*3\r\n")
    assert encode(message, 3).startswith(b">3\r\n")


def test_pubsub_introspection(h: Harness) -> None:
    a, b = h.new_session(), h.new_session()
    h("SUBSCRIBE", "x", "y", session=a)
    h("SUBSCRIBE", "y", session=b)
    h("PSUBSCRIBE", "z*", "w*", session=b)
    assert sorted(h("PUBSUB", "CHANNELS")) == [b"x", b"y"]
    assert h("PUBSUB", "CHANNELS", "x*") == [b"x"]
    assert h("PUBSUB", "NUMSUB", "x", "y", "none") == [b"x", 1, b"y", 2, b"none", 0]
    assert h("PUBSUB", "NUMPAT") == 2
    assert h.err("PUBSUB", "NUMPAT", "x") == "ERR syntax error"
    assert h.err("PUBSUB", "WHAT").startswith("ERR unknown subcommand 'WHAT'")


def test_closed_sessions_lose_subscriptions(h: Harness) -> None:
    sub = h.new_session()
    h("SUBSCRIBE", "c", session=sub)
    h("PSUBSCRIBE", "c*", session=sub)
    h.engine.close_session(sub)
    assert h("PUBLISH", "c", "m") == 0
    assert h("PUBSUB", "NUMPAT") == 0


@pytest.mark.parametrize(
    ("text", "value"),
    [("100", 100), ("1k", 1000), ("1kb", 1024), ("2mb", 2 * 1024**2), ("1G", 10**9)],
)
def test_parse_memory(text: str, value: int) -> None:
    assert parse_memory(text) == value


def test_parse_output_limits() -> None:
    limits = parse_output_limits("normal 0 0 0 pubsub 1mb 512kb 10 slave 0 0 0")
    assert limits["pubsub"] == OutputLimit(1024**2, 512 * 1024, 10)
    assert limits["normal"] == OutputLimit()
    assert "replica" in limits
    for bad in ("pubsub 1mb", "weird 0 0 0", "pubsub x 0 0", "pubsub 0 0 -1"):
        with pytest.raises(ValueError):  # noqa: PT011
            parse_output_limits(bad)


async def test_pubsub_over_tcp() -> None:
    async with (
        running_server() as server,
        raw_client(server) as sub,
        raw_client(server) as pub,
    ):
        await sub.send("SUBSCRIBE", "ch")
        assert await sub.read() == [b"subscribe", b"ch", 1]
        assert await pub.call("PUBLISH", "ch", "hi") == 1
        assert await sub.read() == [b"message", b"ch", b"hi"]
        assert isinstance(await sub.call("GET", "k"), ReplyError)


async def test_resp3_subscriber_gets_push_frames() -> None:
    async with (
        running_server() as server,
        raw_client(server) as sub,
        raw_client(server) as pub,
    ):
        await sub.call("HELLO", "3")
        await sub.send("SUBSCRIBE", "ch")
        assert await sub.read() == Push([b"subscribe", b"ch", 1])
        await pub.call("PUBLISH", "ch", "hi")
        message = await sub.read()
        assert isinstance(message, Push)
        assert await sub.call("ECHO", "still works") == b"still works"


async def test_slow_subscriber_is_disconnected() -> None:
    cfg = KVConfig(
        host="127.0.0.1",
        port=0,
        client_output_buffer_limit="normal 0 0 0 pubsub 1mb 0 0",
    )
    async with (
        running_server(cfg) as server,
        raw_client(server) as sub,
        raw_client(server) as pub,
    ):
        await sub.send("SUBSCRIBE", "firehose")
        assert await sub.read() == [b"subscribe", b"firehose", 1]
        payload = b"x" * (256 * 1024)
        # The subscriber never reads, so its output backs up in the server.
        for _ in range(400):
            receivers = await pub.call("PUBLISH", "firehose", payload)
            if receivers == 0:
                break
        assert receivers == 0
        assert server.engine.stats.output_limit_disconnects == 1
        await eventually(lambda: len(server.connections) == 1)
        assert await pub.call("PING") == b"PONG"
