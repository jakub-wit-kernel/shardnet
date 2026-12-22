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
