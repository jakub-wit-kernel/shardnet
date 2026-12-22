# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.http.errors import HttpError
from shardnet.http.headers import Headers
from shardnet.http.ws_handshake import (
    accept_key,
    check_client_response,
    client_request_headers,
    negotiate_subprotocol,
    server_response_headers,
    validate_upgrade_request,
)

KEY = "dGhlIHNhbXBsZSBub25jZQ=="  # RFC 6455 1.3


def upgrade_headers(**overrides: str | None) -> Headers:
    fields: dict[str, str | None] = {
        "Host": "h",
        "Upgrade": "websocket",
        "Connection": "keep-alive, Upgrade",
        "Sec-WebSocket-Key": KEY,
        "Sec-WebSocket-Version": "13",
    }
    fields.update(overrides)
    return Headers([(k, v) for k, v in fields.items() if v is not None])


def test_accept_key_rfc_example() -> None:
    assert accept_key(KEY) == "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="


def test_valid_request() -> None:
    assert validate_upgrade_request("GET", (1, 1), upgrade_headers()) == KEY
    headers = upgrade_headers(Upgrade="WebSocket", Connection="UPGRADE")
    assert validate_upgrade_request("GET", (1, 1), headers) == KEY


@pytest.mark.parametrize(
    ("method", "version", "overrides", "status"),
    [
        ("POST", (1, 1), {}, 400),
        ("GET", (1, 0), {}, 400),
        ("GET", (1, 1), {"Upgrade": "h2c"}, 400),
        ("GET", (1, 1), {"Upgrade": None}, 400),
        ("GET", (1, 1), {"Connection": "keep-alive"}, 400),
        ("GET", (1, 1), {"Sec-WebSocket-Version": "8"}, 426),
        ("GET", (1, 1), {"Sec-WebSocket-Version": None}, 426),
        ("GET", (1, 1), {"Sec-WebSocket-Key": None}, 400),
        ("GET", (1, 1), {"Sec-WebSocket-Key": "c2hvcnQ="}, 400),
        ("GET", (1, 1), {"Sec-WebSocket-Key": "not base64!!"}, 400),
        ("GET", (1, 1), {"Sec-WebSocket-Key": "kéy"}, 400),
    ],
)
def test_invalid_requests(
    method: str, version: tuple[int, int], overrides: dict[str, str | None], status: int
) -> None:
    with pytest.raises(HttpError) as info:
        validate_upgrade_request(method, version, upgrade_headers(**overrides))
    assert info.value.status == status
    if status == 426:
        assert info.value.headers == [("Sec-WebSocket-Version", "13")]


def test_duplicate_keys_are_rejected() -> None:
    headers = upgrade_headers()
    headers.add("Sec-WebSocket-Key", KEY)
    with pytest.raises(HttpError):
        validate_upgrade_request("GET", (1, 1), headers)


def test_origin_allow_list() -> None:
    allowed = ["https://app.example"]
    ok = upgrade_headers(Origin="https://app.example/")
    assert validate_upgrade_request("GET", (1, 1), ok, allowed_origins=allowed) == KEY
    for headers in (upgrade_headers(Origin="https://evil.example"), upgrade_headers()):
        with pytest.raises(HttpError) as info:
            validate_upgrade_request("GET", (1, 1), headers, allowed_origins=allowed)
        assert info.value.status == 403


def test_subprotocol_negotiation() -> None:
    headers = upgrade_headers(**{"Sec-WebSocket-Protocol": "chat.v2, chat.v1"})
    headers.add("Sec-WebSocket-Protocol", "superchat")
    assert negotiate_subprotocol(headers, ["chat.v1", "superchat"]) == "chat.v1"
    assert negotiate_subprotocol(headers, ["CHAT.V1"]) is None
    assert negotiate_subprotocol(upgrade_headers(), ["chat"]) is None


def test_server_response_headers() -> None:
    headers = server_response_headers(KEY, "chat")
    assert headers["sec-websocket-accept"] == accept_key(KEY)
    assert headers["sec-websocket-protocol"] == "chat"
    assert "sec-websocket-protocol" not in server_response_headers(KEY, None)


def test_client_round_trip() -> None:
    key, request = client_request_headers(["a", "b"], origin="https://o")
    assert request["sec-websocket-protocol"] == "a, b"
    assert request["origin"] == "https://o"
    server_key = validate_upgrade_request("GET", (1, 1), request)
    response = server_response_headers(server_key, "b")
    assert check_client_response(101, response, key, ["a", "b"]) == "b"
    other_key, _ = client_request_headers()
    assert other_key != key


@pytest.mark.parametrize(
    ("status", "mutate", "message"),
    [
        (200, None, "status 200"),
        (101, ("Upgrade", "h2c"), "Upgrade"),
        (101, ("Connection", "close"), "Connection"),
        (101, ("Sec-WebSocket-Accept", "wrong"), "Accept"),
        (101, ("Sec-WebSocket-Extensions", "permessage-deflate"), "extension"),
        (101, ("Sec-WebSocket-Protocol", "zzz"), "unoffered"),
    ],
)
def test_client_rejects_bad_responses(
    status: int, mutate: tuple[str, str] | None, message: str
) -> None:
    response = server_response_headers(KEY, None)
    if mutate is not None:
        response.set(*mutate)
    with pytest.raises(ConnectionError, match=message):
        check_client_response(status, response, KEY, ["chat"])
