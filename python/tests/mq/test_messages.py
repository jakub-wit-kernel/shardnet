# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.mq import messages as m
from shardnet.mq.codec import FrameDecoder, encode_frame
from shardnet.mq.errors import ErrorCode, MQError
from shardnet.mq.schema import Struct

SAMPLES: list[tuple[m.ApiKey, Struct, Struct]] = [
    (
        m.ApiKey.API_VERSIONS,
        m.ApiVersionsRequest(),
        m.ApiVersionsResponse(0, [m.ApiVersionRange(1, 0, 2)]),
    ),
    (
        m.ApiKey.METADATA,
        m.MetadataRequest(["a", "b"]),
        m.MetadataResponse("127.0.0.1", 7092, [m.TopicMetadata(0, "a", 3)]),
    ),
    (
        m.ApiKey.CREATE_TOPICS,
        m.CreateTopicsRequest(
            [m.CreatableTopic("t", 4, [m.ConfigEntry("fsync", "always")])]
        ),
        m.CreateTopicsResponse([m.TopicResult("t", 9, "exists")]),
    ),
    (
        m.ApiKey.DELETE_TOPICS,
        m.DeleteTopicsRequest(["t"]),
        m.DeleteTopicsResponse([m.TopicResult("t", 0)]),
    ),
    (
        m.ApiKey.LIST_TOPICS,
        m.ListTopicsRequest(),
        m.ListTopicsResponse(
            [
                m.TopicListing(
                    "t",
                    [m.PartitionInfo(0, 0, 10, 10, 4096, 1)],
                    [m.ConfigEntry("segment_bytes", "1024")],
                )
            ]
        ),
    ),
    (
        m.ApiKey.PRODUCE,
        m.ProduceRequest(
            m.ACKS_ALL,
            1000,
            [m.ProduceTopic("t", [m.ProducePartition(0, b"batch-bytes")])],
        ),
        m.ProduceResponse(
            [m.ProduceTopicResult("t", [m.ProducePartitionResult(0, 0, 42, 0)])]
        ),
    ),
    (
        m.ApiKey.FETCH,
        m.FetchRequest(
            500, 1, 1 << 20, [m.FetchTopic("t", [m.FetchPartition(1, 10, 4096)])]
        ),
        m.FetchResponse(
            [m.FetchTopicResult("t", [m.FetchPartitionResult(1, 0, 20, 5, b"data")])]
        ),
    ),
    (
        m.ApiKey.LIST_OFFSETS,
        m.ListOffsetsRequest(
            [m.ListOffsetsTopic("t", [m.ListOffsetsPartition(0, m.EARLIEST_TIMESTAMP)])]
        ),
        m.ListOffsetsResponse(
            [m.ListOffsetsTopicResult("t", [m.ListOffsetsPartitionResult(0, 0, 7)])]
        ),
    ),
    (
        m.ApiKey.JOIN_GROUP,
        m.JoinGroupRequest(
            "g",
            10_000,
            "",
            "client",
            "consumer",
            [m.GroupProtocol("range", b"sub")],
            30_000,
        ),
        m.JoinGroupResponse(
            0, 3, "range", "m-1", "m-2", [m.JoinGroupMember("m-1", b"sub")]
        ),
    ),
    (
        m.ApiKey.SYNC_GROUP,
        m.SyncGroupRequest("g", 3, "m-1", [m.SyncGroupAssignment("m-1", b"a")]),
        m.SyncGroupResponse(0, b"a"),
    ),
    (
        m.ApiKey.HEARTBEAT,
        m.HeartbeatRequest("g", 3, "m-1"),
        m.HeartbeatResponse(23),
    ),
    (
        m.ApiKey.LEAVE_GROUP,
        m.LeaveGroupRequest("g", "m-1"),
        m.LeaveGroupResponse(0),
    ),
    (
        m.ApiKey.OFFSET_COMMIT,
        m.OffsetCommitRequest(
            "g",
            3,
            "m-1",
            [m.OffsetCommitTopic("t", [m.OffsetCommitPartition(0, 99, "meta")])],
        ),
        m.OffsetCommitResponse(
            [m.OffsetCommitTopicResult("t", [m.PartitionError(0, 22)])]
        ),
    ),
    (
        m.ApiKey.OFFSET_FETCH,
        m.OffsetFetchRequest("g", [m.OffsetFetchTopic("t", [0, 1])]),
        m.OffsetFetchResponse(
            0,
            [m.OffsetFetchTopicResult("t", [m.OffsetFetchPartition(0, 99, "meta")])],
        ),
    ),
    (
        m.ApiKey.DESCRIBE_GROUPS,
        m.DescribeGroupsRequest(["g"]),
        m.DescribeGroupsResponse(
            [
                m.GroupDescription(
                    0,
                    "g",
                    "Stable",
                    3,
                    "consumer",
                    "range",
                    "m-1",
                    [m.GroupMemberDescription("m-1", "c", "127.0.0.1", b"s", b"a")],
                )
            ]
        ),
    ),
    (
        m.ApiKey.LIST_GROUPS,
        m.ListGroupsRequest(),
        m.ListGroupsResponse(0, [m.GroupListing("g", "Stable", "consumer")]),
    ),
    (
        m.ApiKey.DELETE_GROUPS,
        m.DeleteGroupsRequest(["g", "h"]),
        m.DeleteGroupsResponse([m.GroupResult("g", 0), m.GroupResult("h", 28)]),
    ),
]


@pytest.mark.parametrize(("key", "request_body", "response_body"), SAMPLES)
def test_every_version_round_trips_through_frames(
    key: m.ApiKey, request_body: Struct, response_body: Struct
) -> None:
    spec = m.APIS[key]
    for version in range(spec.min_version, spec.max_version + 1):
        req_frame = m.encode_request(key, version, 77, request_body)
        (decoded,) = FrameDecoder().feed(encode_frame(req_frame))
        got_spec, got = m.decode_request(decoded)
        assert got_spec is spec
        assert type(got) is type(request_body)
        resp_frame = m.encode_response(decoded, response_body)
        assert resp_frame.request_id == 77
        assert resp_frame.is_response
        (resp,) = FrameDecoder().feed(encode_frame(resp_frame))
        assert type(m.decode_response(resp, spec, version)) is type(response_body)
        if version == spec.max_version:
            assert got == request_body
            assert m.decode_response(resp, spec, version) == response_body


def test_every_api_has_a_sample() -> None:
    assert {key for key, _, _ in SAMPLES} == set(m.APIS)


def test_metadata_request_for_all_topics() -> None:
    frame = m.encode_request(m.ApiKey.METADATA, 0, 1, m.MetadataRequest(None))
    _, body = m.decode_request(frame)
    assert isinstance(body, m.MetadataRequest)
    assert body.topics is None


def test_unknown_api_key() -> None:
    frame = m.encode_request(m.ApiKey.METADATA, 0, 1, m.MetadataRequest(None))
    bogus = type(frame)(999, 0, 1, frame.payload)
    with pytest.raises(MQError) as info:
        m.decode_request(bogus)
    assert info.value.code is ErrorCode.INVALID_REQUEST


def test_unsupported_version() -> None:
    frame = m.encode_request(m.ApiKey.METADATA, 9, 1, m.MetadataRequest(None))
    with pytest.raises(MQError) as info:
        m.decode_request(frame)
    assert info.value.code is ErrorCode.UNSUPPORTED_VERSION


def test_undecodable_body_is_invalid_request() -> None:
    frame = m.encode_request(m.ApiKey.DELETE_TOPICS, 0, 1, m.DeleteTopicsRequest([]))
    broken = type(frame)(frame.api_key, 0, 1, b"\x00\x00\x00\x05")
    with pytest.raises(MQError) as info:
        m.decode_request(broken)
    assert info.value.code is ErrorCode.INVALID_REQUEST


def test_error_response_raises_typed_error() -> None:
    req = m.encode_request(m.ApiKey.METADATA, 0, 5, m.MetadataRequest(None))
    frame = m.error_response(req, ErrorCode.UNSUPPORTED_VERSION, "too new")
    assert frame.is_error
    assert frame.request_id == 5
    with pytest.raises(MQError) as info:
        m.decode_response(frame, m.APIS[m.ApiKey.METADATA], 0)
    assert info.value.code is ErrorCode.UNSUPPORTED_VERSION
    assert info.value.message == "too new"


def test_garbled_response_is_corrupt_message() -> None:
    req = m.encode_request(m.ApiKey.METADATA, 0, 5, m.MetadataRequest(None))
    bad = type(req)(req.api_key, 0, 5, b"\x01", 1)
    with pytest.raises(MQError) as info:
        m.decode_response(bad, m.APIS[m.ApiKey.METADATA], 0)
    assert info.value.code is ErrorCode.CORRUPT_MESSAGE


def test_fetch_v0_omits_log_start_offset() -> None:
    body = m.FetchResponse(
        [m.FetchTopicResult("t", [m.FetchPartitionResult(0, 0, 20, 5, b"x")])]
    )
    req = m.encode_request(m.ApiKey.FETCH, 0, 1, m.FetchRequest(0, 0, 0, []))
    v0 = m.decode_response(m.encode_response(req, body), m.APIS[m.ApiKey.FETCH], 0)
    assert isinstance(v0, m.FetchResponse)
    part = v0.topics[0].partitions[0]
    assert part.log_start_offset == -1
    assert part.records == b"x"
    assert len(body.to_bytes(0)) == len(body.to_bytes(1)) - 8


def test_join_group_v0_has_no_rebalance_timeout() -> None:
    body = m.JoinGroupRequest("g", 5000, "", "c", "consumer", [], 60_000)
    frame = m.encode_request(m.ApiKey.JOIN_GROUP, 0, 1, body)
    _, v0 = m.decode_request(frame)
    assert isinstance(v0, m.JoinGroupRequest)
    assert v0.rebalance_timeout_ms == -1
    assert v0.session_timeout_ms == 5000


def test_offset_fetch_for_all_topics() -> None:
    frame = m.encode_request(
        m.ApiKey.OFFSET_FETCH, 0, 1, m.OffsetFetchRequest("g", None)
    )
    _, body = m.decode_request(frame)
    assert isinstance(body, m.OffsetFetchRequest)
    assert body.topics is None
