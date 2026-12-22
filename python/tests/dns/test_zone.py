# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from pathlib import Path

import pytest

from shardnet.dns.constants import RRClass, RRType
from shardnet.dns.errors import ZoneError, ZoneSyntaxError
from shardnet.dns.message import ResourceRecord
from shardnet.dns.name import Name
from shardnet.dns.zone import Zone, load_zone
from shardnet.dns.zonefile import parse_zone_text

ORIGIN = Name.from_text("example.com.")

HEAD = """\
$TTL 300
@ SOA ns1 hostmaster 1 7200 900 604800 60
@ NS ns1
ns1 A 192.0.2.53
"""


def zone(body: str = "", head: str = HEAD) -> Zone:
    return Zone.from_records(ORIGIN, parse_zone_text(head + body, ORIGIN))


def n(text: str) -> Name:
    return Name.from_text(text, ORIGIN)


def test_valid_zone_has_no_problems() -> None:
    z = zone("www A 192.0.2.1\n")
    assert z.validate() == []
    z.check()
    assert z.serial == 1
    assert len(z) == 4


def test_rrsets_merge_and_drop_duplicates() -> None:
    z = zone("www A 192.0.2.1\nwww A 192.0.2.2\nwww 10 A 192.0.2.1\n")
    rrset = z.get(n("www"), RRType.A)
    assert rrset is not None
    assert len(rrset.rdatas) == 2
    assert rrset.ttl == 10  # the lowest TTL in the set wins


def test_lookup_is_case_insensitive() -> None:
    z = zone("WWW A 192.0.2.1\n")
    assert z.get(n("www"), RRType.A) is not None
    assert z.node(n("wWw")) is not None
    assert z.get(n("www"), RRType.AAAA) is None
    assert z.node(n("nope")) is None


def test_empty_non_terminals_exist() -> None:
    z = zone("a.b.c A 192.0.2.1\n")
    assert z.name_exists(n("a.b.c"))
    assert z.name_exists(n("b.c"))
    assert z.name_exists(n("c"))
    assert z.node(n("b.c")) is None
    assert not z.name_exists(n("x.c"))
    assert not z.name_exists(n("a.b.c.d"))


def test_records_iterate_everything() -> None:
    z = zone("www A 192.0.2.1\n")
    texts = sorted(rr.to_text(ORIGIN) for rr in z.records())
    assert "www\t300\tIN\tA\t192.0.2.1" in texts
    assert next(z.names()) == ORIGIN


def test_records_outside_the_zone_or_class_are_refused() -> None:
    z = Zone(ORIGIN)
    with pytest.raises(ZoneError, match="outside the zone"):
        z.add(ResourceRecord.from_text("www.example.org. 60 A 192.0.2.1"))
    with pytest.raises(ZoneError, match="wrong class"):
        z.add(ResourceRecord.from_text("www.example.com. 60 CH TXT x"))


def test_rrset_renaming_for_synthesis() -> None:
    z = zone("* A 192.0.2.1\n")
    rrset = z.get(n("*"), RRType.A)
    assert rrset is not None
    (rr,) = rrset.records(owner=n("x"), ttl=5)
    assert (rr.name, rr.ttl, rr.rrclass) == (n("x"), 5, RRClass.IN)


def test_find_cut_returns_the_highest_delegation() -> None:
    z = zone("sub NS ns.sub\nns.sub A 192.0.2.9\ndeep.sub NS x.example.net.\n")
    cut = z.find_cut(n("a.deep.sub"))
    assert cut is not None
    assert cut.name == n("sub")
    assert z.find_cut(n("www")) is None
    assert z.find_cut(ORIGIN) is None  # apex NS is not a delegation
    assert z.find_cut(Name.from_text("example.org.")) is None


@pytest.mark.parametrize(
    ("head", "body", "problem"),
    [
        ("$TTL 1\n@ NS ns.example.net.\n", "", "no SOA record at the apex"),
        (
            HEAD,
            "@ SOA ns2 hostmaster 2 1 1 1 1\n",
            "2 SOA records at the apex",
        ),
        ("$TTL 1\n@ SOA ns1 h 1 1 1 1 1\n", "", "no NS records at the apex"),
        (HEAD, "sub SOA ns1 h 1 1 1 1 1\n", "not the apex"),
        (HEAD, "www CNAME a\nwww A 192.0.2.1\n", "CNAME at www.example.com. next to A"),
        (HEAD, "www CNAME a\nwww CNAME b\n", "2 CNAME records at www.example.com."),
        (HEAD, "@ CNAME other.example.net.\n", "next to NS, SOA"),
        (HEAD, "sub NS ns.sub\n", "no glue for ns.sub.example.com."),
        (HEAD, "@ NS ns2\n", "name server ns2.example.com. has no address"),
        (
            HEAD,
            "sub NS ns.example.net.\nwww.sub A 192.0.2.1\nwww.sub TXT x\n",
            "TXT at www.sub.example.com. is hidden by the delegation",
        ),
        (
            HEAD,
            "sub NS ns.example.net.\nsub MX 1 mail\n",
            "MX at sub.example.com. is hidden",
        ),
    ],
)
def test_validation_problems(head: str, body: str, problem: str) -> None:
    problems = zone(body, head).validate()
    assert any(problem in p for p in problems), problems
    with pytest.raises(ZoneError, match=r"zone example\.com\."):
        zone(body, head).check()


def test_glue_and_out_of_zone_delegations_are_fine() -> None:
    body = (
        "sub NS ns.sub\nns.sub A 192.0.2.9\nns.sub AAAA 2001:db8::9\n"
        "ext NS ns.example.net.\nsib NS ns.sub\n"
    )
    assert zone(body).validate() == []


def test_missing_soa_property() -> None:
    with pytest.raises(ZoneError, match="no SOA"):
        _ = Zone(ORIGIN).soa


def test_load_zone_from_file(tmp_path: Path) -> None:
    path = tmp_path / "example.zone"
    path.write_text("$ORIGIN example.com.\n" + HEAD + "www A 192.0.2.1\n")
    z = load_zone(path)
    assert z.origin == ORIGIN
    assert z.get(n("www"), RRType.A) is not None


def test_load_zone_with_explicit_origin_and_include(tmp_path: Path) -> None:
    (tmp_path / "hosts.inc").write_text("www A 192.0.2.1\n")
    path = tmp_path / "example.zone"
    path.write_text(HEAD + "$INCLUDE hosts.inc\n")
    z = load_zone(path, ORIGIN)
    assert z.get(n("www"), RRType.A) is not None


def test_load_zone_reports_invalid_data(tmp_path: Path) -> None:
    path = tmp_path / "bad.zone"
    path.write_text("$ORIGIN example.com.\n" + HEAD + "www CNAME a\nwww TXT b\n")
    with pytest.raises(ZoneError, match="CNAME at www"):
        load_zone(path)


def test_load_zone_needs_one_soa_to_find_the_origin(tmp_path: Path) -> None:
    path = tmp_path / "nosoa.zone"
    path.write_text("$ORIGIN example.com.\n$TTL 1\nwww A 192.0.2.1\n")
    with pytest.raises(ZoneError, match="cannot tell the origin"):
        load_zone(path)


def test_load_zone_syntax_error(tmp_path: Path) -> None:
    path = tmp_path / "syntax.zone"
    path.write_text("$ORIGIN example.com.\n$TTL 1\nwww A\n")
    with pytest.raises(ZoneSyntaxError, match=r"syntax\.zone:3"):
        load_zone(path)


def test_to_text_round_trips_through_the_parser(tmp_path: Path) -> None:
    z = zone(
        'b A 192.0.2.2\na.b TXT "x y"\n@ MX 10 mail.example.net.\n'
        "* AAAA 2001:db8::1\nsub NS ns.sub\nns.sub A 192.0.2.9\n"
    )
    text = z.to_text()
    lines = text.splitlines()
    assert lines[0] == "$ORIGIN example.com."
    assert lines[1].startswith("@\t300\tIN\tSOA\t")
    assert lines.index("b\t300\tIN\tA\t192.0.2.2") < lines.index(
        'a.b\t300\tIN\tTXT\t"x y"'
    )
    path = tmp_path / "dump.zone"
    path.write_text(text)
    again = load_zone(path)
    assert sorted(rr.to_text() for rr in again.records()) == sorted(
        rr.to_text() for rr in z.records()
    )
    assert again.to_text() == text
