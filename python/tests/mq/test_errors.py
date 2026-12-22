# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.common.errors import ShardnetError
from shardnet.mq.errors import ErrorCode, MQError, raise_for_code


def test_parse_maps_unknown_values_to_server_error() -> None:
    assert ErrorCode.parse(3) is ErrorCode.UNKNOWN_TOPIC_OR_PARTITION
    assert ErrorCode.parse(999) is ErrorCode.UNKNOWN_SERVER_ERROR


def test_error_carries_code_and_message() -> None:
    err = MQError(ErrorCode.INVALID_TOPIC, "bad name")
    assert isinstance(err, ShardnetError)
    assert err.code is ErrorCode.INVALID_TOPIC
    assert str(err) == "INVALID_TOPIC: bad name"
    assert str(MQError(ErrorCode.INVALID_TOPIC)) == "INVALID_TOPIC"


@pytest.mark.parametrize(
    ("code", "retriable"),
    [
        (ErrorCode.REQUEST_TIMED_OUT, True),
        (ErrorCode.BROKER_SHUTTING_DOWN, True),
        (ErrorCode.NETWORK_ERROR, True),
        (ErrorCode.ILLEGAL_GENERATION, False),
        (ErrorCode.MESSAGE_TOO_LARGE, False),
    ],
)
def test_retriable_classification(code: ErrorCode, retriable: bool) -> None:
    assert MQError(code).retriable is retriable


def test_raise_for_code() -> None:
    raise_for_code(0)
    with pytest.raises(MQError) as info:
        raise_for_code(ErrorCode.OFFSET_OUT_OF_RANGE, "offset 9")
    assert info.value.code is ErrorCode.OFFSET_OUT_OF_RANGE
