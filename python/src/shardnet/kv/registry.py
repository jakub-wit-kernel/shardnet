# SPDX-License-Identifier: Apache-2.0
"""The command table: names, arities, flags and key positions.

Command modules register handlers with the :func:`command` decorator.
The spec mirrors Redis's command table closely enough to answer COMMAND
INFO and to let the engine apply cross-cutting rules (authentication,
the pub/sub subset, MULTI queueing, OOM rejection) from flags rather
than from checks scattered across handlers.

Flags used:

``write`` / ``readonly``  whether the command may change the keyspace
``denyoom``               refused when over ``maxmemory``
``admin``                 administrative (CONFIG, SAVE, CLIENT KILL ...)
``noauth``                allowed before AUTH (AUTH, HELLO, QUIT)
``pubsub``                allowed in RESP2 subscribed state
``tx``                    runs immediately inside MULTI instead of queueing
``nomulti``               refused inside MULTI
``blocking``              may block the client
``fast``                  O(1) or O(log n)
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

if TYPE_CHECKING:
    from .session import Session

__all__ = ["BLOCKED", "COMMANDS", "NO_REPLY", "CommandSpec", "Handler", "command"]

Handler = Callable[["Session", list[bytes]], Any]


class _Marker:
    def __init__(self, name: str) -> None:
        self._name = name

    def __repr__(self) -> str:
        return self._name


# Returned by handlers that already sent their replies through the session
# (SUBSCRIBE and friends answer once per channel).
NO_REPLY: Final[Any] = _Marker("NO_REPLY")
# Returned by blocking commands that queued the client; the reply follows
# later through the session.
BLOCKED: Final[Any] = _Marker("BLOCKED")

_KNOWN_FLAGS: Final = frozenset(
    {
        "write",
        "readonly",
        "denyoom",
        "admin",
        "noauth",
        "pubsub",
        "tx",
        "nomulti",
        "blocking",
        "fast",
    }
)


@dataclass(frozen=True, slots=True)
class CommandSpec:
    """One command. ``last_key`` may be negative, counting from the end."""

    name: str
    handler: Handler
    arity: int
    flags: frozenset[str]
    first_key: int
    last_key: int
    key_step: int

    @property
    def is_write(self) -> bool:
        return "write" in self.flags

    def arity_ok(self, argc: int) -> bool:
        return argc == self.arity if self.arity > 0 else argc >= -self.arity

    def keys(self, argv: list[bytes]) -> list[bytes]:
        """The key arguments of ``argv`` according to the key spec."""
        if self.first_key <= 0:
            return []
        last = self.last_key if self.last_key >= 0 else len(argv) + self.last_key
        return argv[self.first_key : last + 1 : self.key_step]


COMMANDS: dict[bytes, CommandSpec] = {}


def command(
    name: str,
    arity: int,
    flags: str = "",
    keys: tuple[int, int, int] = (0, 0, 0),
) -> Callable[[Handler], Handler]:
    """Register the decorated function as the handler for ``name``."""
    flag_set = frozenset(flags.split())
    unknown = flag_set - _KNOWN_FLAGS
    if unknown:
        raise ValueError(f"unknown command flags {sorted(unknown)}")

    def register(handler: Handler) -> Handler:
        key = name.lower().encode()
        if key in COMMANDS:
            raise ValueError(f"command {name!r} registered twice")
        COMMANDS[key] = CommandSpec(name.lower(), handler, arity, flag_set, *keys)
        return handler

    return register
