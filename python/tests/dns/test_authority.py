# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.dns.authority import MAX_CNAME_CHAIN, Authority
from shardnet.dns.constants import Flag, Rcode, RRClass, RRType
from shardnet.dns.message import Message, Question
from shardnet.dns.name import Name
from shardnet.dns.zone import Zone
from shardnet.dns.zonefile import parse_zone_text

ORIGIN = Name.from_text("example.com.")

ZONE = """\
$TTL 3600
@       SOA ns1 hostmaster 1 7200 900 604800 300
@       NS  ns1
ns1     A   192.0.2.53
www     A   192.0.2.1
www     A   192.0.2.2
www     TXT "web"
a.b.c   A   192.0.2.3
alias   CNAME www
chain1  CNAME chain2
chain2  CNAME alias
dangling CNAME missing
outside CNAME www.example.org.
into-sub CNAME www.sub
loop1   CNAME loop2
loop2   CNAME loop1
@       MX  10 mail
@       MX  20 mx.example.net.
mail    A   192.0.2.25
mail    AAAA 2001:db8::25
_sip._udp SRV 0 0 5060 www
"""

SUB = """\
$TTL 60
@   SOA ns1 hostmaster 7 1 1 1 30
@   NS  ns1
ns1 A   192.0.2.54
www A   192.0.2.100
"""


def make_zone(text: str, origin: Name = ORIGIN) -> Zone:
    return Zone.from_records(origin, parse_zone_text(text, origin))


@pytest.fixture
def authority() -> Authority:
    sub = Name.from_text("sub.example.com.")
    return Authority([make_zone(ZONE), make_zone(SUB, sub)])


def ask(
    auth: Authority, name: str, rrtype: int = RRType.A, rrclass: int = RRClass.IN
) -> Message:
    query = Message(
        id=42,
        flags=Flag.RD,
        questions=[Question(Name.from_text(name), rrtype, rrclass)],
    )
    return auth.answer(query)


def answers(resp: Message) -> list[str]:
    return [rr.to_text() for rr in resp.answer]


def test_exact_answer_is_authoritative(authority: Authority) -> None:
    resp = ask(authority, "www.example.com.")
    assert resp.id == 42
    assert resp.rcode == Rcode.NOERROR
    assert resp.flags == Flag.QR | Flag.AA | Flag.RD
    assert answers(resp) == [
        "www.example.com.\t3600\tIN\tA\t192.0.2.1",
        "www.example.com.\t3600\tIN\tA\t192.0.2.2",
    ]
    assert resp.authority == []


def test_answer_keeps_the_query_case(authority: Authority) -> None:
    resp = ask(authority, "WWW.Example.COM.")
    assert resp.question.name.to_text() == "WWW.Example.COM."
    assert len(resp.answer) == 2


def test_nxdomain_carries_soa_with_negative_ttl(authority: Authority) -> None:
    resp = ask(authority, "nope.example.com.")
    assert resp.rcode == Rcode.NXDOMAIN
    assert Flag.AA in resp.flags
    assert resp.answer == []
    (soa,) = resp.authority
    assert soa.rrtype == RRType.SOA
    assert soa.name == ORIGIN
    assert soa.ttl == 300  # min(SOA TTL 3600, MINIMUM 300)


def test_nodata_for_missing_type(authority: Authority) -> None:
    resp = ask(authority, "www.example.com.", RRType.AAAA)
    assert resp.rcode == Rcode.NOERROR
    assert resp.answer == []
    assert [rr.rrtype for rr in resp.authority] == [RRType.SOA]


def test_nodata_for_empty_non_terminal(authority: Authority) -> None:
    for name in ("b.c.example.com.", "c.example.com."):
        resp = ask(authority, name)
        assert resp.rcode == Rcode.NOERROR, name
        assert [rr.rrtype for rr in resp.authority] == [RRType.SOA]


def test_any_returns_every_rrset(authority: Authority) -> None:
    resp = ask(authority, "www.example.com.", RRType.ANY)
    assert sorted({rr.rrtype for rr in resp.answer}) == [RRType.A, RRType.TXT]


def test_longest_matching_zone_wins(authority: Authority) -> None:
    resp = ask(authority, "www.sub.example.com.")
    assert answers(resp) == ["www.sub.example.com.\t60\tIN\tA\t192.0.2.100"]
    neg = ask(authority, "x.sub.example.com.")
    assert neg.authority[0].name == Name.from_text("sub.example.com.")
    assert neg.authority[0].ttl == 30


def test_names_outside_every_zone_are_refused(authority: Authority) -> None:
    resp = ask(authority, "www.example.org.")
    assert resp.rcode == Rcode.REFUSED
    assert Flag.AA not in resp.flags
    assert resp.answer == resp.authority == []
    assert ask(authority, "com.").rcode == Rcode.REFUSED


def test_other_classes_are_refused(authority: Authority) -> None:
    assert ask(authority, "www.example.com.", rrclass=RRClass.CH).rcode == Rcode.REFUSED


def test_replace_swaps_zones_and_rejects_duplicates(authority: Authority) -> None:
    authority.replace([make_zone(SUB, ORIGIN)])
    assert [z.origin for z in authority.zones] == [ORIGIN]
    assert answers(ask(authority, "www.example.com.")) == [
        "www.example.com.\t60\tIN\tA\t192.0.2.100"
    ]
    with pytest.raises(ValueError, match="given twice"):
        authority.replace([make_zone(ZONE), make_zone(ZONE)])


def test_cname_chain_is_followed_within_the_zone(authority: Authority) -> None:
    resp = ask(authority, "chain1.example.com.")
    assert resp.rcode == Rcode.NOERROR
    assert Flag.AA in resp.flags
    assert [(rr.name.to_text(), rr.rrtype) for rr in resp.answer] == [
        ("chain1.example.com.", RRType.CNAME),
        ("chain2.example.com.", RRType.CNAME),
        ("alias.example.com.", RRType.CNAME),
        ("www.example.com.", RRType.A),
        ("www.example.com.", RRType.A),
    ]


def test_cname_query_returns_the_cname_itself(authority: Authority) -> None:
    resp = ask(authority, "alias.example.com.", RRType.CNAME)
    assert answers(resp) == ["alias.example.com.\t3600\tIN\tCNAME\twww.example.com."]


def test_cname_to_missing_name_is_nxdomain_with_the_chain(authority: Authority) -> None:
    resp = ask(authority, "dangling.example.com.")
    assert resp.rcode == Rcode.NXDOMAIN
    assert [rr.rrtype for rr in resp.answer] == [RRType.CNAME]
    assert [rr.rrtype for rr in resp.authority] == [RRType.SOA]


def test_cname_to_missing_type_is_nodata(authority: Authority) -> None:
    resp = ask(authority, "alias.example.com.", RRType.MX)
    assert resp.rcode == Rcode.NOERROR
    assert [rr.rrtype for rr in resp.answer] == [RRType.CNAME]
    assert [rr.rrtype for rr in resp.authority] == [RRType.SOA]


def test_cname_leaving_the_zone_stops(authority: Authority) -> None:
    for name in ("outside.example.com.", "into-sub.example.com."):
        resp = ask(authority, name)
        assert resp.rcode == Rcode.NOERROR
        assert [rr.rrtype for rr in resp.answer] == [RRType.CNAME], name
        assert resp.authority == []


def test_cname_loop_terminates(authority: Authority) -> None:
    resp = ask(authority, "loop1.example.com.")
    assert resp.rcode == Rcode.NOERROR
    assert [rr.name.to_text() for rr in resp.answer] == [
        "loop1.example.com.",
        "loop2.example.com.",
    ]


def test_long_cname_chain_is_capped() -> None:
    lines = [f"c{i} CNAME c{i + 1}" for i in range(MAX_CNAME_CHAIN + 5)]
    auth = Authority([make_zone(ZONE + "\n".join(lines) + "\n")])
    resp = ask(auth, "c0.example.com.")
    assert len(resp.answer) == MAX_CNAME_CHAIN


WILD = """\
$TTL 3600
@         SOA ns1 hostmaster 1 7200 900 604800 300
@         NS  ns1
ns1       A   192.0.2.53
*         A   192.0.2.200
*         TXT "wild"
host      A   192.0.2.1
sub.empty A   192.0.2.2
*.cnames  CNAME host
*.dangle  CNAME nothing.host
x.*.ent   A   192.0.2.9
"""


@pytest.fixture
def wild() -> Authority:
    return Authority([make_zone(WILD)])


def test_wildcard_synthesizes_with_the_query_name(wild: Authority) -> None:
    resp = ask(wild, "anything.example.com.")
    assert resp.rcode == Rcode.NOERROR
    assert Flag.AA in resp.flags
    assert answers(resp) == ["anything.example.com.\t3600\tIN\tA\t192.0.2.200"]


def test_wildcard_matches_several_labels_deep(wild: Authority) -> None:
    resp = ask(wild, "a.b.c.example.com.", RRType.TXT)
    assert answers(resp) == ['a.b.c.example.com.\t3600\tIN\tTXT\t"wild"']


def test_wildcard_nodata_for_a_type_it_lacks(wild: Authority) -> None:
    resp = ask(wild, "anything.example.com.", RRType.MX)
    assert resp.rcode == Rcode.NOERROR
    assert resp.answer == []
    assert [rr.rrtype for rr in resp.authority] == [RRType.SOA]


def test_existing_names_are_not_wildcarded(wild: Authority) -> None:
    resp = ask(wild, "host.example.com.", RRType.TXT)
    assert resp.answer == []  # NODATA: host exists, so * does not apply
    assert resp.rcode == Rcode.NOERROR


def test_below_an_existing_name_the_wildcard_does_not_apply(wild: Authority) -> None:
    # host.example.com. is the closest encloser and has no * below it.
    assert ask(wild, "x.host.example.com.").rcode == Rcode.NXDOMAIN


def test_empty_non_terminal_shields_names_below_it(wild: Authority) -> None:
    assert ask(wild, "empty.example.com.").rcode == Rcode.NOERROR
    assert ask(wild, "empty.example.com.").answer == []
    resp = ask(wild, "other.empty.example.com.")
    assert resp.rcode == Rcode.NXDOMAIN


def test_wildcard_that_is_itself_an_empty_non_terminal(wild: Authority) -> None:
    resp = ask(wild, "foo.ent.example.com.")
    assert resp.rcode == Rcode.NOERROR
    assert resp.answer == []


def test_literal_wildcard_query(wild: Authority) -> None:
    resp = ask(wild, "*.example.com.")
    assert answers(resp) == ["*.example.com.\t3600\tIN\tA\t192.0.2.200"]


def test_wildcard_cname_is_synthesized_and_followed(wild: Authority) -> None:
    resp = ask(wild, "www.cnames.example.com.")
    assert [rr.to_text() for rr in resp.answer] == [
        "www.cnames.example.com.\t3600\tIN\tCNAME\thost.example.com.",
        "host.example.com.\t3600\tIN\tA\t192.0.2.1",
    ]


def test_wildcard_cname_to_nowhere(wild: Authority) -> None:
    resp = ask(wild, "x.dangle.example.com.")
    assert resp.rcode == Rcode.NXDOMAIN
    assert [rr.name.to_text() for rr in resp.answer] == ["x.dangle.example.com."]


DELEG = """\
$TTL 3600
@          SOA ns1 hostmaster 1 7200 900 604800 300
@          NS  ns1
ns1        A   192.0.2.53
child      NS  ns1.child
child      NS  ns2.child
child      NS  ns.example.net.
child      DS  \\# 4 01020304
ns1.child  A   192.0.2.71
ns1.child  AAAA 2001:db8::71
ns2.child  A   192.0.2.72
to-child   CNAME www.child
"""


@pytest.fixture
def deleg() -> Authority:
    return Authority([make_zone(DELEG)])


def test_referral_for_names_below_a_cut(deleg: Authority) -> None:
    for name in (
        "www.child.example.com.",
        "child.example.com.",
        "a.b.child.example.com.",
    ):
        resp = ask(deleg, name)
        assert resp.rcode == Rcode.NOERROR
        assert Flag.AA not in resp.flags, name
        assert resp.answer == []
        assert sorted(rr.to_text() for rr in resp.authority) == [
            "child.example.com.\t3600\tIN\tNS\tns.example.net.",
            "child.example.com.\t3600\tIN\tNS\tns1.child.example.com.",
            "child.example.com.\t3600\tIN\tNS\tns2.child.example.com.",
        ]
        assert [rr.to_text() for rr in resp.additional] == [
            "ns1.child.example.com.\t3600\tIN\tA\t192.0.2.71",
            "ns1.child.example.com.\t3600\tIN\tAAAA\t2001:db8::71",
            "ns2.child.example.com.\t3600\tIN\tA\t192.0.2.72",
        ]


def test_glue_names_themselves_get_referrals(deleg: Authority) -> None:
    resp = ask(deleg, "ns1.child.example.com.")
    assert Flag.AA not in resp.flags
    assert resp.answer == []
    assert len(resp.authority) == 3


def test_ds_at_the_cut_is_answered_by_the_parent(deleg: Authority) -> None:
    resp = ask(deleg, "child.example.com.", RRType.DS)
    assert Flag.AA in resp.flags
    assert [rr.rrtype for rr in resp.answer] == [RRType.DS]
    below = ask(deleg, "x.child.example.com.", RRType.DS)
    assert Flag.AA not in below.flags


def test_cname_into_a_delegation_keeps_aa(deleg: Authority) -> None:
    resp = ask(deleg, "to-child.example.com.")
    assert Flag.AA in resp.flags
    assert [rr.rrtype for rr in resp.answer] == [RRType.CNAME]
    assert {rr.rrtype for rr in resp.authority} == {RRType.NS}


def test_apex_ns_is_an_answer_not_a_referral(deleg: Authority) -> None:
    resp = ask(deleg, "example.com.", RRType.NS)
    assert Flag.AA in resp.flags
    assert [rr.rrtype for rr in resp.answer] == [RRType.NS]


def test_mx_answer_adds_in_zone_addresses(authority: Authority) -> None:
    resp = ask(authority, "example.com.", RRType.MX)
    assert len(resp.answer) == 2
    assert [rr.to_text() for rr in resp.additional] == [
        "mail.example.com.\t3600\tIN\tA\t192.0.2.25",
        "mail.example.com.\t3600\tIN\tAAAA\t2001:db8::25",
    ]


def test_srv_and_ns_answers_add_addresses(authority: Authority) -> None:
    srv = ask(authority, "_sip._udp.example.com.", RRType.SRV)
    assert [rr.name.to_text() for rr in srv.additional] == ["www.example.com."] * 2
    ns = ask(authority, "example.com.", RRType.NS)
    assert [rr.to_text() for rr in ns.additional] == [
        "ns1.example.com.\t3600\tIN\tA\t192.0.2.53"
    ]


def test_additional_records_are_not_repeated() -> None:
    zone = ZONE + "@ MX 30 mail\n@ MX 40 MAIL\n"
    resp = ask(Authority([make_zone(zone)]), "example.com.", RRType.MX)
    assert len(resp.answer) == 4
    assert [rr.rrtype for rr in resp.additional] == [RRType.A, RRType.AAAA]
