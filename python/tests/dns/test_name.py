# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.dns.errors import TextError
from shardnet.dns.name import ROOT, Name, reverse_name


def test_parse_absolute_and_relative() -> None:
    origin = Name.from_text("example.com.")
    assert Name.from_text("www.example.com.").labels == (b"www", b"example", b"com")
    assert Name.from_text("www", origin) == Name.from_text("www.example.com.")
    assert Name.from_text("@", origin) is origin
    # Without an origin, relative text is taken as absolute.
    assert Name.from_text("www.example.com") == Name.from_text("www.example.com.")


def test_root() -> None:
    assert Name.from_text(".") == ROOT
    assert ROOT.is_root()
    assert ROOT.to_text() == "."
    assert ROOT.wire_length == 1
    assert len(ROOT) == 0


def test_comparison_ignores_case_but_output_keeps_it() -> None:
    mixed = Name.from_text("WWW.Example.COM.")
    lower = Name.from_text("www.example.com.")
    assert mixed == lower
    assert hash(mixed) == hash(lower)
    assert mixed.to_text() == "WWW.Example.COM."
    assert {mixed: 1}[lower] == 1
    assert mixed != "www.example.com."


def test_only_ascii_letters_fold() -> None:
    assert Name([b"\xc4"]) != Name([b"\xe4"])


def test_escaped_dot_stays_in_label() -> None:
    name = Name.from_text(r"a\.b.example.")
    assert name.labels == (b"a.b", b"example")
    assert name.to_text() == r"a\.b.example."


def test_decimal_escapes() -> None:
    name = Name.from_text(r"\000\255x\065.test.")
    assert name.labels[0] == b"\x00\xffxA"
    assert name.to_text() == r"\000\255xA.test."


@pytest.mark.parametrize(
    ("label", "text"),
    [
        (b"a b", r"a\032b"),
        (b'q"', r"q\""),
        (b"(x);", r"\(x\)\;"),
        (b"@$", r"\@\$"),
        (b"back\\slash", r"back\\slash"),
        (b"\x7f", r"\127"),
    ],
)
def test_special_characters_are_escaped(label: bytes, text: str) -> None:
    name = Name([label])
    assert name.to_text(omit_final_dot=True) == text
    assert Name.from_text(name.to_text()) == name
    assert Name.from_text(name.to_text()).labels == (label,)


@pytest.mark.parametrize(
    "bad",
    ["", "a..b.", ".a.", "..", "trailing\\", r"\25", r"\256.x.", r"\2a1.x."],
)
def test_malformed_text(bad: str) -> None:
    with pytest.raises(TextError):
        Name.from_text(bad)


def test_label_length_limit() -> None:
    assert len(Name([b"a" * 63]).labels[0]) == 63
    with pytest.raises(TextError, match="label longer"):
        Name([b"a" * 64])
    with pytest.raises(TextError, match="label longer"):
        Name.from_text("a" * 64 + ".com.")


def test_name_length_limit() -> None:
    # 4 labels of 62 octets: 1 + 4 * 63 = 253 octets, two short of the limit.
    ok = Name([b"x" * 62] * 4)
    assert ok.wire_length == 253
    assert Name([b"y", *ok.labels]).wire_length == 255
    with pytest.raises(TextError, match="name longer"):
        Name([b"yy", *ok.labels])


def test_empty_label_rejected() -> None:
    with pytest.raises(TextError, match="empty label"):
        Name([b"a", b""])


def test_non_ascii_text_becomes_utf8() -> None:
    assert Name.from_text("bücher.de.").labels[0] == "bücher".encode()


def test_parent_and_prepend() -> None:
    name = Name.from_text("a.b.c.")
    assert name.parent() == Name.from_text("b.c.")
    assert name.parent().parent().parent() == ROOT
    assert name.prepend(b"*").is_wildcard()
    assert not name.is_wildcard()
    with pytest.raises(ValueError, match="no parent"):
        ROOT.parent()


def test_subdomain_is_label_wise_and_case_insensitive() -> None:
    zone = Name.from_text("Example.com.")
    assert Name.from_text("www.EXAMPLE.com.").is_subdomain(zone)
    assert zone.is_subdomain(zone)
    assert zone.is_subdomain(ROOT)
    assert not Name.from_text("badexample.com.").is_subdomain(zone)
    assert not Name.from_text("com.").is_subdomain(zone)


def test_relativize_and_relative_text() -> None:
    origin = Name.from_text("example.com.")
    www = Name.from_text("a.www.example.com.")
    assert www.relativize(origin).labels == (b"a", b"www")
    assert www.to_relative_text(origin) == "a.www"
    assert origin.to_relative_text(origin) == "@"
    assert Name.from_text("other.org.").to_relative_text(origin) == "other.org."
    assert www.to_relative_text(ROOT) == "a.www.example.com."
    with pytest.raises(ValueError, match="not under"):
        Name.from_text("other.org.").relativize(origin)


def test_concatenate_checks_the_limit() -> None:
    long = Name([b"x" * 63] * 3)
    assert Name.from_text("a.").concatenate(ROOT) == Name.from_text("a.")
    with pytest.raises(TextError):
        long.concatenate(long)


def test_ancestors_walk_up_to_stop() -> None:
    walk = list(Name.from_text("a.b.example.").ancestors(Name.from_text("example.")))
    assert [n.to_text() for n in walk] == ["a.b.example.", "b.example.", "example."]
    with pytest.raises(ValueError, match="not under"):
        list(Name.from_text("x.org.").ancestors(Name.from_text("example.")))


def test_reverse_names() -> None:
    assert reverse_name("192.0.2.1").to_text() == "1.2.0.192.in-addr.arpa."
    v6 = reverse_name("2001:db8::1").to_text()
    assert v6.startswith("1.0.0.0.")
    assert v6.endswith(".8.b.d.0.1.0.0.2.ip6.arpa.")
    assert len(reverse_name("::1")) == 34
    with pytest.raises(TextError, match="not an IP"):
        reverse_name("example.com")
