# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from pathlib import Path

import pytest

from shardnet.dns.constants import Flag, Rcode, RRType
from shardnet.dns.errors import DnsError
from shardnet.dns.message import Message, Question
from shardnet.dns.name import Name
from shardnet.dns.service import DnsConfig, DnsService, ZoneSource, load_zones
from shardnet.dns.transport import Server, new_query_id, udp_exchange

from .fakes import FakeUpstream, answer

ZONE = """\
$TTL 300
@     SOA ns1 hostmaster {serial} 2 3 4 60
@     NS  ns1
ns1   A   192.0.2.53
www   A   {address}
"""


def write_zone(
    path: Path, serial: int = 1, address: str = "192.0.2.1", origin: bool = True
) -> Path:
    head = "$ORIGIN example.com.\n" if origin else ""
    path.write_text(head + ZONE.format(serial=serial, address=address))
    return path


def query(name: str, rd: bool = True) -> Message:
    return Message(
        id=new_query_id(),
        flags=Flag.RD if rd else Flag(0),
        questions=[Question(Name.from_text(name), RRType.A)],
    )


async def ask(service: DnsService, name: str, rd: bool = True) -> Message:
    return await udp_exchange(query(name, rd), Server("127.0.0.1", service.port), 2)


def test_zone_source_parsing() -> None:
    assert ZoneSource.parse("z.db") == ZoneSource(Path("z.db"))
    assert ZoneSource.parse("example.org=z.db") == ZoneSource(
        Path("z.db"), Name.from_text("example.org.")
    )


def test_duplicate_zones_are_refused(tmp_path: Path) -> None:
    path = write_zone(tmp_path / "a.zone")
    with pytest.raises(DnsError, match="more than once"):
        load_zones([ZoneSource(path), ZoneSource(path)])


def test_service_config_checks(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="at least one zone"):
        DnsService(DnsConfig(port=0))
    zones = [ZoneSource(tmp_path / "z")]
    with pytest.raises(ValueError, match="udp_payload"):
        DnsService(DnsConfig(port=0, zones=zones, udp_payload=100))


def test_rate_limit_is_optional(tmp_path: Path) -> None:
    zones = [ZoneSource(tmp_path / "z")]
    assert DnsService(DnsConfig(port=0, zones=zones)).server.rate_limiter is None
    limited = DnsService(DnsConfig(port=0, zones=zones, rate_limit=50, rate_burst=5))
    assert limited.server.rate_limiter is not None
    assert limited.server.rate_limiter.burst == 5


async def test_zones_forwarding_and_refusal(tmp_path: Path) -> None:
    async with FakeUpstream(answer("www.example.org. 60 IN A 192.0.2.99")) as up:
        service = DnsService(
            DnsConfig(
                port=0,
                zones=[ZoneSource(write_zone(tmp_path / "z"))],
                forwarders=[up.server],
            )
        )
        await service.start()
        try:
            local = await ask(service, "www.example.com.")
            forwarded = await ask(service, "www.example.org.")
            not_recursive = await ask(service, "www.example.org.", rd=False)
        finally:
            await service.stop(1)
    assert Flag.AA in local.flags
    assert local.answer[0].rdata.to_text() == "192.0.2.1"
    assert Flag.RA in forwarded.flags
    assert forwarded.answer[0].rdata.to_text() == "192.0.2.99"
    assert not_recursive.rcode == Rcode.REFUSED
    assert len(up.received) == 1


async def test_authoritative_only_refuses_other_names(tmp_path: Path) -> None:
    service = DnsService(
        DnsConfig(port=0, zones=[ZoneSource(write_zone(tmp_path / "z"))])
    )
    await service.start()
    try:
        assert (await ask(service, "www.example.org.")).rcode == Rcode.REFUSED
    finally:
        await service.stop(1)


async def test_zone_with_explicit_origin(tmp_path: Path) -> None:
    path = write_zone(tmp_path / "z", origin=False)
    service = DnsService(
        DnsConfig(port=0, zones=[ZoneSource(path, Name.from_text("example.net."))])
    )
    await service.start()
    try:
        assert len((await ask(service, "www.example.net.")).answer) == 1
    finally:
        await service.stop(1)


async def test_reload_swaps_in_new_data(tmp_path: Path) -> None:
    path = write_zone(tmp_path / "z")
    service = DnsService(DnsConfig(port=0, zones=[ZoneSource(path)]))
    await service.start()
    try:
        write_zone(path, serial=2, address="192.0.2.42")
        assert await service.reload()
        resp = await ask(service, "www.example.com.")
        assert resp.answer[0].rdata.to_text() == "192.0.2.42"
        assert service.authority.zones[0].serial == 2
    finally:
        await service.stop(1)


async def test_failed_reload_keeps_the_old_zones(tmp_path: Path) -> None:
    path = write_zone(tmp_path / "z")
    service = DnsService(DnsConfig(port=0, zones=[ZoneSource(path)]))
    await service.start()
    try:
        path.write_text("$ORIGIN example.com.\n$TTL 1\nwww CNAME a\nwww A 192.0.2.1\n")
        assert not await service.reload()
        path.unlink()
        assert not await service.reload()
        resp = await ask(service, "www.example.com.")
        assert resp.answer[0].rdata.to_text() == "192.0.2.1"
    finally:
        await service.stop(1)


async def test_start_fails_on_a_bad_zone(tmp_path: Path) -> None:
    path = tmp_path / "bad.zone"
    path.write_text("$ORIGIN example.com.\n$TTL 1\nwww A 192.0.2.1\n")
    service = DnsService(DnsConfig(port=0, zones=[ZoneSource(path)]))
    with pytest.raises(DnsError):
        await service.start()
