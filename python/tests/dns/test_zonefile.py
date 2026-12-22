# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from pathlib import Path

import pytest

from shardnet.dns.constants import RRClass, RRType
from shardnet.dns.errors import ZoneSyntaxError
from shardnet.dns.message import ResourceRecord
from shardnet.dns.name import Name
from shardnet.dns.rdata import MX, SOA, TXT
from shardnet.dns.zonefile import MAX_INCLUDE_DEPTH, ZoneReader, parse_zone_text

ORIGIN = Name.from_text("example.com.")

ZONE = """\
$TTL 1h
@   IN  SOA ns1 hostmaster (
            2026122201 ; serial
            7200       ; refresh
            900 1w
            300 )
    IN  NS  ns1
    IN  NS  ns2.example.net.
    MX  10 mail
ns1     A   192.0.2.53
www 300 A   192.0.2.1
        AAAA 2001:db8::1
mail    A   192.0.2.25
txt     TXT "hello; world" "(not a paren)"
"""


def records(text: str, origin: Name | None = ORIGIN) -> list[ResourceRecord]:
    return parse_zone_text(text, origin, source="test.zone")


def by_text(rrs: list[ResourceRecord]) -> list[str]:
    return [rr.to_text(ORIGIN) for rr in rrs]


def test_full_zone() -> None:
    assert by_text(records(ZONE)) == [
        "@\t3600\tIN\tSOA\tns1 hostmaster 2026122201 7200 900 604800 300",
        "@\t3600\tIN\tNS\tns1",
        "@\t3600\tIN\tNS\tns2.example.net.",
        "@\t3600\tIN\tMX\t10 mail",
        "ns1\t3600\tIN\tA\t192.0.2.53",
        "www\t300\tIN\tA\t192.0.2.1",
        "www\t3600\tIN\tAAAA\t2001:db8::1",
        "mail\t3600\tIN\tA\t192.0.2.25",
        'txt\t3600\tIN\tTXT\t"hello; world" "(not a paren)"',
    ]
    soa = records(ZONE)[0].rdata
    assert isinstance(soa, SOA)
    assert soa.minimum == 300


def test_output_parses_back() -> None:
    original = records(ZONE)
    text = "\n".join(rr.to_text(ORIGIN) for rr in original)
    assert records(text) == original


def test_origin_directive_and_relative_names() -> None:
    rrs = records(
        "$TTL 60\n$ORIGIN sub\nhost A 192.0.2.1\n$ORIGIN other.org.\n@ MX 1 mx\n"
    )
    assert rrs[0].name == Name.from_text("host.sub.example.com.")
    assert rrs[1].name == Name.from_text("other.org.")
    assert rrs[1].rdata == MX(1, Name.from_text("mx.other.org."))


def test_origin_from_the_file_alone() -> None:
    rrs = records("$ORIGIN example.org.\n$TTL 5\nwww A 192.0.2.1\n", origin=None)
    assert rrs[0].name == Name.from_text("www.example.org.")


def test_record_needs_an_origin() -> None:
    with pytest.raises(ZoneSyntaxError, match=r"test\.zone:1: record before"):
        records("www.example.org. 60 A 192.0.2.1\n", origin=None)
    with pytest.raises(ZoneSyntaxError, match="must be absolute"):
        records("$ORIGIN relative\n", origin=None)


def test_ttl_inheritance_without_ttl_directive() -> None:
    rrs = records("a 100 A 192.0.2.1\nb A 192.0.2.2\nc 5 A 192.0.2.3\nd A 192.0.2.4\n")
    assert [rr.ttl for rr in rrs] == [100, 100, 5, 5]


def test_ttl_directive_beats_the_last_explicit_ttl() -> None:
    rrs = records("$TTL 30\na 100 A 192.0.2.1\nb A 192.0.2.2\n")
    assert [rr.ttl for rr in rrs] == [100, 30]


def test_missing_ttl_is_an_error() -> None:
    with pytest.raises(ZoneSyntaxError, match=r"test.zone:2: no TTL"):
        records("\na A 192.0.2.1\n")


def test_class_inheritance_and_ttl_class_order() -> None:
    rrs = records(
        "$TTL 1\na CH TXT x\nb TXT y\nc 5 IN A 192.0.2.1\nd IN 6 A 192.0.2.2\n"
    )
    assert [rr.rrclass for rr in rrs] == [RRClass.CH, RRClass.CH, RRClass.IN, 1]
    assert [rr.ttl for rr in rrs] == [1, 1, 5, 6]


def test_owner_inheritance() -> None:
    rrs = records("$TTL 1\nwww A 192.0.2.1\n  A 192.0.2.2\n\tTXT x\nftp A 192.0.2.3\n")
    owners = [rr.name.to_relative_text(ORIGIN) for rr in rrs]
    assert owners == ["www", "www", "www", "ftp"]


def test_indented_first_record_has_no_owner() -> None:
    with pytest.raises(ZoneSyntaxError, match="no previous owner"):
        records("$TTL 1\n  A 192.0.2.1\n")


def test_at_sign_and_absolute_owners() -> None:
    rrs = records("$TTL 1\n@ A 192.0.2.1\nwww.example.com. A 192.0.2.2\n")
    assert [rr.name for rr in rrs] == [ORIGIN, Name.from_text("www.example.com.")]


def test_escaped_owner_names() -> None:
    (rr,) = records("$TTL 1\na\\.b A 192.0.2.1\n")
    assert rr.name.labels[0] == b"a.b"


def test_quoted_strings_with_escapes() -> None:
    (rr,) = records('$TTL 1\nt TXT "a \\"quoted\\" word" "semi;colon" \\065BC\n')
    assert rr.rdata == TXT((b'a "quoted" word', b"semi;colon", b"ABC"))


def test_comments_and_blank_lines() -> None:
    text = (
        "; header\n\n$TTL 1 ; one second\n\nwww A 192.0.2.1 ; trailing\n   ; indented\n"
    )
    assert len(records(text)) == 1


def test_multiline_record_reports_its_first_line() -> None:
    with pytest.raises(ZoneSyntaxError, match=r"test.zone:3: SOA needs 7 fields"):
        records("$TTL 1\n\n@ SOA ns1 host (\n 1 2 3\n 4 )\n")


def test_errors_carry_file_and_line() -> None:
    with pytest.raises(ZoneSyntaxError) as info:
        records("$TTL 1\nwww A 192.0.2.1\nbad A 999.1.1.1\n")
    assert info.value.source == "test.zone"
    assert info.value.line == 3


@pytest.mark.parametrize(
    ("text", "match"),
    [
        ("$TTL\n", r"\$TTL takes one value"),
        ("$TTL 1 2\n", r"\$TTL takes one value"),
        ("$TTL soon\n", "invalid TTL"),
        ("$ORIGIN\n", r"\$ORIGIN takes one name"),
        ("$GENERATE 1-10 a$ A 1.2.3.$\n", "unsupported directive"),
        ("$TTL 1\nwww BOGUS x\n", "unknown type"),
        ("$TTL 1\nwww A\n", "A needs 1 field"),
        ("$TTL 1\nwww\n", "no type"),
        ("$TTL 1\nwww A 1.2.3.4 )\n", "unbalanced"),
        ('$TTL 1\nwww TXT "open\n', "unterminated"),
        ("$TTL 1\n" + "a" * 64 + " A 1.2.3.4\n", "label longer"),
    ],
)
def test_syntax_errors(text: str, match: str) -> None:
    with pytest.raises(ZoneSyntaxError, match=match):
        records(text)


def test_unknown_types_in_generic_form() -> None:
    (rr,) = records("$TTL 1\nx TYPE65280 \\# 2 abcd\n")
    assert rr.rrtype == 65280
    assert rr.to_text(ORIGIN) == "x\t1\tIN\tTYPE65280\t\\# 2 abcd"


def test_all_types_parse() -> None:
    text = """$TTL 60
@ SOA ns1 host 1 2 3 4 5
@ NS ns1
ns1 A 192.0.2.1
ns1 AAAA 2001:db8::1
alias CNAME www
ptr PTR www
@ MX 0 .
@ TXT "x"
_sip._tcp SRV 0 0 5060 sip
@ CAA 0 issue "ca.example"
"""
    assert {rr.rrtype for rr in records(text)} == {
        RRType.SOA, RRType.NS, RRType.A, RRType.AAAA, RRType.CNAME,
        RRType.PTR, RRType.MX, RRType.TXT, RRType.SRV, RRType.CAA,
    }  # fmt: skip


def write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    return path


def read_file(
    path: Path, base: Path, origin: Name | None = ORIGIN
) -> list[ResourceRecord]:
    reader = ZoneReader(base_dir=base)
    reader.read_file(path, origin)
    return reader.records


def test_include_with_its_own_origin(tmp_path: Path) -> None:
    write(tmp_path / "hosts.inc", "web A 192.0.2.80\n")
    main = write(
        tmp_path / "main.zone",
        "$TTL 60\n$INCLUDE hosts.inc sub\nafter A 192.0.2.1\n  TXT x\n",
    )
    rrs = read_file(main, tmp_path)
    assert [rr.name.to_text() for rr in rrs] == [
        "web.sub.example.com.",
        "after.example.com.",
        "after.example.com.",
    ]
    assert rrs[0].ttl == 60


def test_include_does_not_change_the_parent_origin(tmp_path: Path) -> None:
    write(tmp_path / "inc/part.zone", "$ORIGIN elsewhere.org.\nx A 192.0.2.1\n")
    main = write(
        tmp_path / "main.zone", '$TTL 1\n$INCLUDE "inc/part.zone"\ny A 192.0.2.2\n'
    )
    names = [rr.name.to_text() for rr in read_file(main, tmp_path)]
    assert names == ["x.elsewhere.org.", "y.example.com."]


def test_errors_in_included_files_name_that_file(tmp_path: Path) -> None:
    write(tmp_path / "bad.inc", "ok A 192.0.2.1\nbad A nope\n")
    main = write(tmp_path / "main.zone", "$TTL 1\n$INCLUDE bad.inc\n")
    with pytest.raises(ZoneSyntaxError) as info:
        read_file(main, tmp_path)
    assert info.value.source.endswith("bad.inc")
    assert info.value.line == 2


def test_include_cannot_escape_the_base_directory(tmp_path: Path) -> None:
    base = tmp_path / "zones"
    write(tmp_path / "secret.txt", "x A 192.0.2.1\n")
    main = write(base / "main.zone", "$TTL 1\n$INCLUDE ../secret.txt\n")
    with pytest.raises(ZoneSyntaxError, match="outside"):
        read_file(main, base)
    absolute = write(base / "abs.zone", f"$INCLUDE {tmp_path / 'secret.txt'}\n")
    with pytest.raises(ZoneSyntaxError, match="outside"):
        read_file(absolute, base)


def test_include_symlink_out_of_the_base_is_refused(tmp_path: Path) -> None:
    base = tmp_path / "zones"
    write(tmp_path / "secret.txt", "x A 192.0.2.1\n")
    base.mkdir()
    (base / "link.inc").symlink_to(tmp_path / "secret.txt")
    main = write(base / "main.zone", "$TTL 1\n$INCLUDE link.inc\n")
    with pytest.raises(ZoneSyntaxError, match="outside"):
        read_file(main, base)


def test_include_loop(tmp_path: Path) -> None:
    write(tmp_path / "a.inc", "$INCLUDE b.inc\n")
    write(tmp_path / "b.inc", "$INCLUDE a.inc\n")
    main = write(tmp_path / "main.zone", "$INCLUDE a.inc\n")
    with pytest.raises(ZoneSyntaxError, match="loop"):
        read_file(main, tmp_path)


def test_include_depth_limit(tmp_path: Path) -> None:
    for i in range(MAX_INCLUDE_DEPTH + 1):
        write(tmp_path / f"{i}.inc", f"$INCLUDE {i + 1}.inc\n")
    main = write(tmp_path / "main.zone", "$INCLUDE 0.inc\n")
    with pytest.raises(ZoneSyntaxError, match="deeper"):
        read_file(main, tmp_path)


def test_include_missing_file(tmp_path: Path) -> None:
    main = write(tmp_path / "main.zone", "\n$INCLUDE nope.inc\n")
    with pytest.raises(ZoneSyntaxError, match=r"main\.zone:2: cannot read 'nope\.inc'"):
        read_file(main, tmp_path)


def test_include_without_base_dir_or_arguments() -> None:
    with pytest.raises(ZoneSyntaxError, match="base directory"):
        records("$INCLUDE x.inc\n")
    with pytest.raises(ZoneSyntaxError, match="file name"):
        records("$INCLUDE\n")
