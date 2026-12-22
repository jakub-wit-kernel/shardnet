# SPDX-License-Identifier: Apache-2.0
"""Request and response types of every API, and their frame encoding.

Each API has a key, a request type, a response type and a supported
version range (:data:`APIS`). Clients learn the broker's ranges with
``API_VERSIONS`` and speak the highest version both sides support.

Per-item failures travel inside response bodies as ``int16`` error
codes, so one bad partition does not fail a whole produce or fetch. When
the broker cannot produce a typed response at all (unknown API,
unsupported version, undecodable body) it answers with a frame carrying
the ``FLAG_ERROR`` flag and an :class:`ErrorBody`.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import IntEnum

from .codec import FLAG_ERROR, FLAG_RESPONSE, Frame
from .errors import ErrorCode, MQError
from .schema import INT16, INT32, INT64, NSTRING, STRING, Struct, field
from .wire import DecodeError

__all__ = [
    "APIS",
    "ApiKey",
    "ApiSpec",
    "ApiVersionsRequest",
    "ApiVersionsResponse",
    "CreateTopicsRequest",
    "CreateTopicsResponse",
    "DeleteTopicsRequest",
    "DeleteTopicsResponse",
    "ErrorBody",
    "ListTopicsRequest",
    "ListTopicsResponse",
    "MetadataRequest",
    "MetadataResponse",
    "decode_request",
    "decode_response",
    "encode_request",
    "encode_response",
    "error_response",
]


class ApiKey(IntEnum):
    API_VERSIONS = 0
    METADATA = 1
    CREATE_TOPICS = 2
    DELETE_TOPICS = 3
    LIST_TOPICS = 4


@dataclass
class ErrorBody(Struct):
    """Body of a ``FLAG_ERROR`` response."""

    error: int = field(INT16)
    message: str | None = field(NSTRING, default=None)


@dataclass
class ConfigEntry(Struct):
    key: str = field(STRING)
    value: str = field(STRING)


# -- API_VERSIONS ----------------------------------------------------------


@dataclass
class ApiVersionsRequest(Struct):
    pass


@dataclass
class ApiVersionRange(Struct):
    api_key: int = field(INT16)
    min_version: int = field(INT16)
    max_version: int = field(INT16)


@dataclass
class ApiVersionsResponse(Struct):
    error: int = field(INT16)
    apis: Sequence[ApiVersionRange] = field(ApiVersionRange, array=True)


# -- METADATA --------------------------------------------------------------


@dataclass
class MetadataRequest(Struct):
    """``topics=None`` asks for every topic."""

    topics: Sequence[str] | None = field(STRING, array=True, nullable=True)


@dataclass
class TopicMetadata(Struct):
    error: int = field(INT16)
    name: str = field(STRING)
    partitions: int = field(INT32)


@dataclass
class MetadataResponse(Struct):
    host: str = field(STRING)
    port: int = field(INT32)
    topics: Sequence[TopicMetadata] = field(TopicMetadata, array=True)


# -- CREATE_TOPICS / DELETE_TOPICS -----------------------------------------


@dataclass
class CreatableTopic(Struct):
    name: str = field(STRING)
    partitions: int = field(INT32)
    configs: Sequence[ConfigEntry] = field(ConfigEntry, array=True, default=[])


@dataclass
class CreateTopicsRequest(Struct):
    topics: Sequence[CreatableTopic] = field(CreatableTopic, array=True)


@dataclass
class TopicResult(Struct):
    name: str = field(STRING)
    error: int = field(INT16)
    message: str | None = field(NSTRING, default=None)


@dataclass
class CreateTopicsResponse(Struct):
    topics: Sequence[TopicResult] = field(TopicResult, array=True)


@dataclass
class DeleteTopicsRequest(Struct):
    names: Sequence[str] = field(STRING, array=True)


@dataclass
class DeleteTopicsResponse(Struct):
    topics: Sequence[TopicResult] = field(TopicResult, array=True)


# -- LIST_TOPICS -----------------------------------------------------------


@dataclass
class ListTopicsRequest(Struct):
    pass


@dataclass
class PartitionInfo(Struct):
    partition: int = field(INT32)
    log_start_offset: int = field(INT64)
    log_end_offset: int = field(INT64)
    high_watermark: int = field(INT64)
    size_bytes: int = field(INT64)
    segments: int = field(INT32)


@dataclass
class TopicListing(Struct):
    name: str = field(STRING)
    partitions: Sequence[PartitionInfo] = field(PartitionInfo, array=True)
    configs: Sequence[ConfigEntry] = field(ConfigEntry, array=True)


@dataclass
class ListTopicsResponse(Struct):
    topics: Sequence[TopicListing] = field(TopicListing, array=True)


# -- registry and frame helpers --------------------------------------------


@dataclass(frozen=True)
class ApiSpec:
    key: ApiKey
    request: type[Struct]
    response: type[Struct]
    min_version: int = 0
    max_version: int = 0


APIS: dict[ApiKey, ApiSpec] = {
    spec.key: spec
    for spec in (
        ApiSpec(ApiKey.API_VERSIONS, ApiVersionsRequest, ApiVersionsResponse),
        ApiSpec(ApiKey.METADATA, MetadataRequest, MetadataResponse),
        ApiSpec(ApiKey.CREATE_TOPICS, CreateTopicsRequest, CreateTopicsResponse),
        ApiSpec(ApiKey.DELETE_TOPICS, DeleteTopicsRequest, DeleteTopicsResponse),
        ApiSpec(ApiKey.LIST_TOPICS, ListTopicsRequest, ListTopicsResponse),
    )
}


def _spec_for(api_key: int) -> ApiSpec:
    try:
        return APIS[ApiKey(api_key)]
    except ValueError:
        raise MQError(ErrorCode.INVALID_REQUEST, f"unknown API key {api_key}") from None


def encode_request(
    api_key: ApiKey, version: int, request_id: int, body: Struct
) -> Frame:
    return Frame(api_key, version, request_id, body.to_bytes(version))


def decode_request(frame: Frame) -> tuple[ApiSpec, Struct]:
    """Decode a request frame, checking the API and its version."""
    spec = _spec_for(frame.api_key)
    if not spec.min_version <= frame.api_version <= spec.max_version:
        raise MQError(
            ErrorCode.UNSUPPORTED_VERSION,
            f"{spec.key.name} v{frame.api_version} not in "
            f"[{spec.min_version}, {spec.max_version}]",
        )
    try:
        return spec, spec.request.from_bytes(frame.payload, frame.api_version)
    except DecodeError as e:
        raise MQError(ErrorCode.INVALID_REQUEST, f"{spec.key.name}: {e}") from None


def encode_response(request: Frame, body: Struct) -> Frame:
    return Frame(
        request.api_key,
        request.api_version,
        request.request_id,
        body.to_bytes(request.api_version),
        FLAG_RESPONSE,
    )


def error_response(request: Frame, code: ErrorCode, message: str = "") -> Frame:
    body = ErrorBody(int(code), message or None)
    return Frame(
        request.api_key,
        request.api_version,
        request.request_id,
        body.to_bytes(),
        FLAG_RESPONSE | FLAG_ERROR,
    )


def decode_response(frame: Frame, spec: ApiSpec, version: int) -> Struct:
    """Decode a response, raising :class:`MQError` for error frames."""
    try:
        if frame.is_error:
            err = ErrorBody.from_bytes(frame.payload)
            raise MQError(ErrorCode.parse(err.error), err.message or "")
        return spec.response.from_bytes(frame.payload, version)
    except DecodeError as e:
        raise MQError(
            ErrorCode.CORRUPT_MESSAGE, f"bad {spec.key.name} response: {e}"
        ) from None
