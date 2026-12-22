# SPDX-License-Identifier: Apache-2.0
"""Error replies and strict argument parsing shared by all commands.

Messages match Redis word for word, because client libraries and tests
written against Redis match on them. Number parsing is deliberately
stricter than Python's ``int()`` / ``float()``: Redis rejects ``+1``,
``01``, ``1_000``, surrounding spaces and NaN, and so do we.
"""

from __future__ import annotations

import math
import re
from typing import Final

from .resp import ReplyError

__all__ = [
    "INDEX_OUT_OF_RANGE",
    "NOT_FLOAT",
    "NOT_INTEGER",
    "NO_SUCH_KEY",
    "SYNTAX",
    "WRONGTYPE",
    "arity_error",
    "parse_float",
    "parse_int",
    "parse_positive_int",
    "parse_timeout",
]

WRONGTYPE: Final = "WRONGTYPE Operation against a key holding the wrong kind of value"
SYNTAX: Final = "ERR syntax error"
NOT_INTEGER: Final = "ERR value is not an integer or out of range"
NOT_FLOAT: Final = "ERR value is not a valid float"
NO_SUCH_KEY: Final = "ERR no such key"
INDEX_OUT_OF_RANGE: Final = "ERR index out of range"

I64_MIN: Final = -(2**63)
I64_MAX: Final = 2**63 - 1

_INT_RE: Final = re.compile(rb"0|-?[1-9][0-9]{0,19}")
_FLOAT_RE: Final = re.compile(
    rb"[+-]?(?:(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?|inf|infinity)",
    re.IGNORECASE,
)


def arity_error(name: str) -> ReplyError:
    return ReplyError(f"ERR wrong number of arguments for '{name.lower()}' command")


def parse_int(arg: bytes, message: str = NOT_INTEGER) -> int:
    """A signed 64-bit integer in canonical decimal form."""
    if _INT_RE.fullmatch(arg) is None:
        raise ReplyError(message)
    value = int(arg)
    if not I64_MIN <= value <= I64_MAX:
        raise ReplyError(message)
    return value


def parse_positive_int(arg: bytes, what: str) -> int:
    """A strictly positive integer, with Redis's "must be positive" message."""
    value = parse_int(arg)
    if value <= 0:
        raise ReplyError(f"ERR {what} must be positive")
    return value


def parse_float(arg: bytes, message: str = NOT_FLOAT) -> float:
    """A finite or infinite double; NaN and Python-only spellings are errors."""
    if _FLOAT_RE.fullmatch(arg) is None:
        raise ReplyError(message)
    value = float(arg)
    if math.isnan(value):
        raise ReplyError(message)
    return value


def parse_timeout(arg: bytes) -> float:
    """A blocking-command timeout in seconds; 0 means wait forever."""
    try:
        value = parse_float(arg)
    except ReplyError:
        raise ReplyError("ERR timeout is not a float or out of range") from None
    if value < 0:
        raise ReplyError("ERR timeout is negative")
    if math.isinf(value):
        raise ReplyError("ERR timeout is out of range")
    return value
