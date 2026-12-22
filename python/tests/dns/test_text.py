# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.dns.errors import TextError, ZoneSyntaxError
from shardnet.dns.text import (
    MAX_TTL,
    Lexer,
    Token,
    decode_string,
    parse_int,
    parse_ttl,
    quote_string,
    tokenize,
)


def texts(line: str) -> list[str]:
    return [t.text for t in tokenize(line)]


def test_blank_separated_tokens() -> None:
    assert texts("www  300\tIN A 192.0.2.1") == ["www", "300", "IN", "A", "192.0.2.1"]
    assert tokenize("") == []
    assert tokenize("   ; only a comment") == []


def test_comments_end_a_line() -> None:
    assert texts("a b ; c d") == ["a", "b"]
    assert texts("a;b") == ["a"]


def test_quoted_strings_keep_blanks_and_metacharacters() -> None:
    tokens = tokenize('TXT "hello world; (x)" plain')
    assert tokens == [
        Token("TXT"),
        Token("hello world; (x)", quoted=True),
        Token("plain"),
    ]


def test_escaped_quote_inside_quotes() -> None:
    (token,) = tokenize(r'"say \"hi\""')
    assert token.text == r"say \"hi\""
    assert decode_string(token) == b'say "hi"'


def test_escaped_blank_and_semicolon_stay_in_token() -> None:
    assert texts(r"a\ b c\;d") == [r"a\ b", r"c\;d"]


def test_empty_quoted_string_is_a_token() -> None:
    assert tokenize('""') == [Token("", quoted=True)]


def test_parentheses_join_lines_and_track_the_first_line() -> None:
    text = "\n\n@ IN SOA ns host (\n  1 ; serial\n  2 3\n  4 5 )\nwww A 1.2.3.4\n"
    entries = list(Lexer(text))
    assert [e.line for e in entries] == [3, 7]
    assert [t.text for t in entries[0].tokens] == [
        "@", "IN", "SOA", "ns", "host", "1", "2", "3", "4", "5",
    ]  # fmt: skip


def test_indentation_marks_owner_inheritance() -> None:
    entries = list(Lexer("www A 1.2.3.4\n  AAAA ::1\n\tTXT x\n"))
    assert [e.indented for e in entries] == [False, True, True]


def test_text_after_closing_paren_stays_in_entry() -> None:
    (entry,) = Lexer("a (\n b ) c\n")
    assert [t.text for t in entry.tokens] == ["a", "b", "c"]
    assert not entry.indented


def test_last_line_without_newline() -> None:
    (entry,) = Lexer("x y")
    assert entry.line == 1


def test_unbalanced_parentheses() -> None:
    with pytest.raises(ZoneSyntaxError, match=r"z\.db:2: unbalanced '\)'"):
        list(Lexer("a\nb )\n", source="z.db"))
    with pytest.raises(ZoneSyntaxError, match=r":1: unbalanced '\('"):
        list(Lexer("a (\nb\n"))


def test_unterminated_quote() -> None:
    with pytest.raises(ZoneSyntaxError, match=":2: unterminated"):
        list(Lexer('ok\nTXT "abc\n"'))


def test_tokenize_rejects_more_than_one_line() -> None:
    with pytest.raises(TextError, match="single line"):
        tokenize("a\nb")


def test_decode_string_escapes() -> None:
    assert decode_string(r"a\065\\\"") == b'aA\\"'
    assert decode_string(r"\000\255") == b"\x00\xff"
    assert decode_string("ü") == "ü".encode()
    for bad in ("x\\", r"\25", r"\256", r"\9x9"):
        with pytest.raises(TextError):
            decode_string(bad)


@pytest.mark.parametrize(
    "data", [b"", b"plain", b'q"uote', b"back\\slash", b"\x00\x7f\xff", b"a b;c"]
)
def test_quote_string_round_trips(data: bytes) -> None:
    (token,) = tokenize(quote_string(data))
    assert token.quoted
    assert decode_string(token) == data


def test_parse_int() -> None:
    assert parse_int("65535", 16) == 65535
    with pytest.raises(TextError, match="16 bits"):
        parse_int("65536", 16)
    for bad in ("", "-1", "1.5", "0x10", "\u0661"):
        with pytest.raises(TextError, match="must be a number"):
            parse_int(bad, 16, "port")


@pytest.mark.parametrize(
    ("text", "seconds"),
    [("0", 0), ("3600", 3600), ("1h", 3600), ("1H30m", 5400), ("2w1d", 1296000)],
)
def test_parse_ttl(text: str, seconds: int) -> None:
    assert parse_ttl(text) == seconds


@pytest.mark.parametrize("bad", ["", "h", "1x", "1h 2m", "m1", "-5", "1h2"])
def test_parse_ttl_rejects_junk(bad: str) -> None:
    with pytest.raises(TextError, match="invalid TTL"):
        parse_ttl(bad)


def test_parse_ttl_limit() -> None:
    assert parse_ttl(str(MAX_TTL)) == MAX_TTL
    with pytest.raises(TextError, match="exceeds"):
        parse_ttl(str(MAX_TTL + 1))


@pytest.mark.parametrize("text", ["a b\\\nc\n", 'a "b\\\n"\n', "a\\", 'x "\\'])
def test_backslash_cannot_escape_a_line_break(text: str) -> None:
    with pytest.raises(ZoneSyntaxError, match=":1: backslash at the end of a line"):
        list(Lexer(text))
