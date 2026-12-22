# SPDX-License-Identifier: Apache-2.0
"""Typed error codes shared by the broker, the wire protocol and clients.

Errors cross the wire as 16-bit codes, never as free text alone, so a
client can decide mechanically whether to retry, refresh metadata,
rejoin its group or give up. :class:`MQError` carries a code on the
Python side; :attr:`MQError.retriable` tells the client library which
failures are transient.
"""

from __future__ import annotations

from enum import IntEnum

from shardnet.common.errors import ShardnetError

__all__ = ["RETRIABLE", "ErrorCode", "MQError", "raise_for_code"]


class ErrorCode(IntEnum):
    """Error codes carried in responses. ``NONE`` means success."""

    NONE = 0
    UNKNOWN_SERVER_ERROR = 1
    CORRUPT_MESSAGE = 2
    UNKNOWN_TOPIC_OR_PARTITION = 3
    OFFSET_OUT_OF_RANGE = 4
    MESSAGE_TOO_LARGE = 5
    INVALID_REQUEST = 6
    UNSUPPORTED_VERSION = 7
    REQUEST_TIMED_OUT = 8
    TOPIC_ALREADY_EXISTS = 9
    INVALID_TOPIC = 10
    INVALID_PARTITIONS = 11
    INVALID_CONFIG = 12
    STORAGE_ERROR = 13
    BROKER_SHUTTING_DOWN = 14
    INVALID_GROUP_ID = 20
    UNKNOWN_MEMBER_ID = 21
    ILLEGAL_GENERATION = 22
    REBALANCE_IN_PROGRESS = 23
    INVALID_SESSION_TIMEOUT = 24
    INCONSISTENT_GROUP_PROTOCOL = 25
    GROUP_MAX_SIZE_REACHED = 26
    GROUP_ID_NOT_FOUND = 27
    GROUP_NOT_EMPTY = 28
    NETWORK_ERROR = 40

    @classmethod
    def parse(cls, value: int) -> ErrorCode:
        """Map a wire value to a code; unknown values become a server error."""
        try:
            return cls(value)
        except ValueError:
            return cls.UNKNOWN_SERVER_ERROR


# Transient conditions: the same request may succeed if sent again,
# possibly after refreshing metadata or reconnecting.
RETRIABLE = frozenset(
    {
        ErrorCode.CORRUPT_MESSAGE,
        ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
        ErrorCode.REQUEST_TIMED_OUT,
        ErrorCode.BROKER_SHUTTING_DOWN,
        ErrorCode.NETWORK_ERROR,
    }
)


class MQError(ShardnetError):
    """A broker or client failure identified by an :class:`ErrorCode`."""

    def __init__(self, code: ErrorCode, message: str = "") -> None:
        text = f"{code.name}: {message}" if message else code.name
        super().__init__(text)
        self.code = code
        self.message = message

    @property
    def retriable(self) -> bool:
        return self.code in RETRIABLE


def raise_for_code(code: int, message: str = "") -> None:
    """Raise :class:`MQError` unless ``code`` is ``NONE``."""
    if code != ErrorCode.NONE:
        raise MQError(ErrorCode.parse(code), message)
