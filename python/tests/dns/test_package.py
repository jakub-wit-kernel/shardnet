# SPDX-License-Identifier: Apache-2.0
"""The public API works as one import, as the package docs show."""

from __future__ import annotations

from shardnet import dns


def test_public_names_resolve() -> None:
    for name in dns.__all__:
        assert getattr(dns, name) is not None, name


async def test_end_to_end_through_the_public_api() -> None:
    zone = dns.Zone(dns.Name.from_text("example.com."))
    for text in (
        "example.com. 60 IN SOA ns1.example.com. h.example.com. 1 2 3 4 5",
        "example.com. 60 IN NS ns1.example.com.",
        "ns1.example.com. 60 IN A 192.0.2.53",
        "www.example.com. 60 IN A 192.0.2.1",
    ):
        zone.add(dns.ResourceRecord.from_text(text))
    zone.check()
    server = dns.DnsServer(dns.Authority([zone]), "127.0.0.1", 0)
    await server.start()
    try:
        resolver = dns.StubResolver([dns.Server("127.0.0.1", server.port)])
        answer = await resolver.resolve("www.example.com", "A")
    finally:
        await server.stop(1)
    (rdata,) = answer
    assert isinstance(rdata, dns.A)
    assert str(rdata.address) == "192.0.2.1"
