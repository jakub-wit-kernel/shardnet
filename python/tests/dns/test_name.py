# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.dns.errors import TextError
from shardnet.dns.name import ROOT, Name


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
