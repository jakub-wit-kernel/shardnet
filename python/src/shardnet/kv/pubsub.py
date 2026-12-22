# SPDX-License-Identifier: Apache-2.0
"""Pub/sub routing: channel and pattern subscriptions.

The hub maps each channel (and each glob pattern) to its subscribed
sessions in subscription order, and each session records its own
channels and patterns, so both "who receives this message" and "drop
everything this client subscribed to" are direct lookups.

Messages are pushed through :meth:`Session.deliver`; the server's output
buffer limits decide whether a subscriber that cannot keep up is
disconnected, so a slow reader cannot make the server buffer without
bound.
"""

from __future__ import annotations

from collections.abc import Callable

from .glob import compile_glob
from .resp import Push
from .session import Session

__all__ = ["PubSubHub"]


class PubSubHub:
    """Channel and pattern subscriptions for all sessions."""

    def __init__(self) -> None:
        self.channels: dict[bytes, dict[Session, None]] = {}
        self.patterns: dict[bytes, dict[Session, None]] = {}
        self._matchers: dict[bytes, Callable[[bytes], bool]] = {}
        self.messages_published = 0

    def subscribe(self, session: Session, channel: bytes) -> bool:
        """True if this is a new subscription for ``session``."""
        if channel in session.channels:
            return False
        session.channels.add(channel)
        self.channels.setdefault(channel, {})[session] = None
        return True

    def unsubscribe(self, session: Session, channel: bytes) -> bool:
        if channel not in session.channels:
            return False
        session.channels.discard(channel)
        subscribers = self.channels.get(channel)
        if subscribers is not None:
            subscribers.pop(session, None)
            if not subscribers:
                del self.channels[channel]
        return True

    def psubscribe(self, session: Session, pattern: bytes) -> bool:
        if pattern in session.patterns:
            return False
        session.patterns.add(pattern)
        if pattern not in self.patterns:
            self._matchers[pattern] = compile_glob(pattern)
        self.patterns.setdefault(pattern, {})[session] = None
        return True

    def punsubscribe(self, session: Session, pattern: bytes) -> bool:
        if pattern not in session.patterns:
            return False
        session.patterns.discard(pattern)
        subscribers = self.patterns.get(pattern)
        if subscribers is not None:
            subscribers.pop(session, None)
            if not subscribers:
                del self.patterns[pattern]
                del self._matchers[pattern]
        return True

    def drop(self, session: Session) -> None:
        """Remove every subscription of a departing session."""
        for channel in list(session.channels):
            self.unsubscribe(session, channel)
        for pattern in list(session.patterns):
            self.punsubscribe(session, pattern)

    def publish(self, channel: bytes, message: bytes) -> int:
        """Deliver ``message``; returns the number of receiving subscriptions."""
        self.messages_published += 1
        receivers = 0
        # Snapshots: a delivery may disconnect a slow subscriber, which
        # unsubscribes it while we iterate.
        for session in list(self.channels.get(channel, ())):
            session.deliver(Push([b"message", channel, message]))
            receivers += 1
        for pattern, subscribers in list(self.patterns.items()):
            if not self._matchers[pattern](channel):
                continue
            for session in list(subscribers):
                session.deliver(Push([b"pmessage", pattern, channel, message]))
                receivers += 1
        return receivers

    def active_channels(self, pattern: bytes | None = None) -> list[bytes]:
        if pattern is None:
            return list(self.channels)
        match = compile_glob(pattern)
        return [c for c in self.channels if match(c)]

    def numsub(self, channel: bytes) -> int:
        return len(self.channels.get(channel, ()))

    def numpat(self) -> int:
        return len(self.patterns)
