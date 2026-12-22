# SPDX-License-Identifier: Apache-2.0
"""Pub/sub commands: (P)SUBSCRIBE, (P)UNSUBSCRIBE, PUBLISH and PUBSUB.

The subscribe family answers with one confirmation per channel, which
is more than one reply for a single command. Those confirmations are
pushed through the session in order and the command itself returns
:data:`~shardnet.kv.registry.NO_REPLY`.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from ..errors import SYNTAX
from ..registry import NO_REPLY, command
from ..resp import Push, ReplyError
from ..session import Session


def _confirm(
    s: Session,
    kind: bytes,
    names: list[bytes],
    current: set[bytes],
    action: Callable[[Session, bytes], bool],
) -> Any:
    targets = names or sorted(current)
    if not targets:
        # Unsubscribing from nothing still gets exactly one reply.
        s.deliver(Push([kind, None, s.subscriptions]))
    for name in targets:
        action(s, name)
        s.deliver(Push([kind, name, s.subscriptions]))
    return NO_REPLY


@command("subscribe", -2, "pubsub nomulti")
def subscribe(s: Session, argv: list[bytes]) -> Any:
    return _confirm(s, b"subscribe", argv[1:], s.channels, s.engine.pubsub.subscribe)


@command("unsubscribe", -1, "pubsub nomulti")
def unsubscribe(s: Session, argv: list[bytes]) -> Any:
    return _confirm(
        s, b"unsubscribe", argv[1:], s.channels, s.engine.pubsub.unsubscribe
    )


@command("psubscribe", -2, "pubsub nomulti")
def psubscribe(s: Session, argv: list[bytes]) -> Any:
    return _confirm(s, b"psubscribe", argv[1:], s.patterns, s.engine.pubsub.psubscribe)


@command("punsubscribe", -1, "pubsub nomulti")
def punsubscribe(s: Session, argv: list[bytes]) -> Any:
    return _confirm(
        s, b"punsubscribe", argv[1:], s.patterns, s.engine.pubsub.punsubscribe
    )


@command("publish", 3, "pubsub fast")
def publish(s: Session, argv: list[bytes]) -> Any:
    return s.engine.pubsub.publish(argv[1], argv[2])


@command("pubsub", -2, "pubsub")
def pubsub(s: Session, argv: list[bytes]) -> Any:
    hub = s.engine.pubsub
    sub = argv[1].upper()
    args = argv[2:]
    if sub == b"CHANNELS":
        if len(args) > 1:
            raise ReplyError(SYNTAX)
        return hub.active_channels(args[0] if args else None)
    if sub == b"NUMSUB":
        return [x for ch in args for x in (ch, hub.numsub(ch))]
    if sub == b"NUMPAT":
        if args:
            raise ReplyError(SYNTAX)
        return hub.numpat()
    raise ReplyError(
        f"ERR unknown subcommand '{argv[1].decode('utf-8', 'replace')}'. "
        "Try PUBSUB HELP."
    )
