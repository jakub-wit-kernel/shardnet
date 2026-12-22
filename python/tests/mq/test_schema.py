# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

import pytest

from shardnet.mq.schema import (
    BOOL,
    BYTES,
    INT16,
    INT32,
    INT64,
    NBYTES,
    NSTRING,
    STRING,
    Struct,
    field,
)
from shardnet.mq.wire import DecodeError


@dataclass
class Item(Struct):
    name: str = field(STRING)
    weight: int = field(INT32)
    note: str | None = field(NSTRING, since=1, default=None)


@dataclass
class Order(Struct):
    order_id: int = field(INT64)
    urgent: bool = field(BOOL)
    payload: bytes = field(BYTES)
    items: Sequence[Item] = field(Item, array=True)
    tags: Sequence[int] | None = field(INT16, array=True, nullable=True, default=None)
    blob: bytes | None = field(NBYTES, since=2, default=None)
    extra: Sequence[str] = field(STRING, array=True, since=2, default=[])


def sample() -> Order:
    return Order(
        order_id=7,
        urgent=True,
        payload=b"\x00\x01",
        items=[Item("a", 1, "fragile"), Item("b", 2)],
        tags=[3, 4],
        blob=b"z",
        extra=["x"],
    )


def test_round_trip_latest_version() -> None:
    order = sample()
    assert Order.from_bytes(order.to_bytes(2), 2) == order


def test_older_versions_drop_newer_fields() -> None:
    order = sample()
    v0 = Order.from_bytes(order.to_bytes(0), 0)
    assert v0.items == [Item("a", 1), Item("b", 2)]
    assert v0.blob is None
    assert v0.extra == []
    v1 = Order.from_bytes(order.to_bytes(1), 1)
    assert v1.items[0].note == "fragile"
    assert len(order.to_bytes(0)) < len(order.to_bytes(1)) < len(order.to_bytes(2))


def test_nullable_array() -> None:
    order = sample()
    order.tags = None
    assert Order.from_bytes(order.to_bytes(0), 0).tags is None


def test_non_nullable_array_refuses_null() -> None:
    order = sample()
    order.items = None  # type: ignore[assignment]
    with pytest.raises(ValueError, match="null array"):
        order.to_bytes(0)


def test_null_in_non_nullable_string_is_a_decode_error() -> None:
    data = b"\xff\xff" + b"\x00\x00\x00\x01"
    with pytest.raises(DecodeError, match="non-null string"):
        Item.from_bytes(data, 0)


def test_trailing_bytes_rejected() -> None:
    with pytest.raises(DecodeError, match="trailing"):
        Item.from_bytes(Item("a", 1).to_bytes(0) + b"\x00", 0)


def test_truncated_input_rejected() -> None:
    data = sample().to_bytes(2)
    for cut in range(len(data)):
        with pytest.raises(DecodeError):
            Order.from_bytes(data[:cut], 2)


def test_default_list_is_not_shared() -> None:
    a = Order(1, False, b"", [])
    b = Order(2, False, b"", [])
    assert isinstance(a.extra, list)
    a.extra.append("x")
    assert b.extra == []


def test_late_field_needs_default() -> None:
    with pytest.raises(TypeError, match="default"):
        field(INT32, since=1)
