# SPDX-License-Identifier: Apache-2.0
"""Header rewriting between the client and the upstream (RFC 9110 7.6).

Hop-by-hop fields describe one connection and must not be forwarded:
the fixed set (Connection, Keep-Alive, TE, Trailer, Transfer-Encoding,
Upgrade, Proxy-*) plus every field the sender named in Connection.
:func:`strip_hop_by_hop` removes them; message framing is then set by
the side that writes the message, so Content-Length and chunking
never leak from one connection to the other.

Requests also gain the de-facto forwarding fields. A trusted proxy in
front of us has already started them, so its values are extended;
anyone else's are replaced, because a client could otherwise plant a
fake X-Forwarded-For for the upstream to believe.
"""

from __future__ import annotations

import re
import secrets

from shardnet.http.headers import Headers

__all__ = [
    "HOP_BY_HOP",
    "REQUEST_ID_HEADER",
    "add_forwarding",
    "add_via",
    "request_id",
    "strip_hop_by_hop",
]

HOP_BY_HOP = frozenset(
    {
        "connection",
        "keep-alive",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    }
)

# Connection may name any field, but naming these would let a client
# strip what the gateway itself must control.
_PROTECTED = frozenset({"host", "content-length", "content-type"})

REQUEST_ID_HEADER = "X-Request-ID"
_REQUEST_ID = re.compile(r"[A-Za-z0-9._:\-]{1,128}")


def strip_hop_by_hop(headers: Headers) -> Headers:
    """A copy of ``headers`` without hop-by-hop fields and Content-Length.

    Content-Length goes too because the writer re-frames the body.
    """
    named = set(headers.get_list("connection")) - _PROTECTED
    out = Headers()
    for name, value in headers.items():
        low = name.lower()
        if low in HOP_BY_HOP or low in named or low.startswith("proxy-"):
            continue
        if low == "content-length":
            continue
        out.add(name, value)
    return out


def add_via(headers: Headers, version: tuple[int, int], pseudonym: str) -> None:
    """Append ``1.1 <pseudonym>`` (the received protocol) to Via."""
    entry = f"{version[0]}.{version[1]} {pseudonym}"
    current = ", ".join(headers.getall("via"))
    headers.set("Via", f"{current}, {entry}" if current else entry)


def add_forwarding(
    headers: Headers,
    *,
    peer: str,
    peer_trusted: bool,
    host: str,
    proto: str = "http",
) -> None:
    """Set X-Forwarded-For, -Proto and -Host on a request being forwarded.

    ``peer`` is the address of the TCP peer and ``host`` the Host the
    client asked for.
    """
    chain = ", ".join(headers.getall("x-forwarded-for")) if peer_trusted else ""
    headers.set("X-Forwarded-For", f"{chain}, {peer}" if chain else peer)
    if not (peer_trusted and "x-forwarded-proto" in headers):
        headers.set("X-Forwarded-Proto", proto)
    if not (peer_trusted and "x-forwarded-host" in headers):
        if host:
            headers.set("X-Forwarded-Host", host)
        else:
            headers.remove("X-Forwarded-Host")


def request_id(headers: Headers) -> str:
    """The well-formed X-Request-ID of a request, or a new random one."""
    current = headers.get(REQUEST_ID_HEADER)
    if current is not None and _REQUEST_ID.fullmatch(current):
        return current
    return secrets.token_hex(16)
