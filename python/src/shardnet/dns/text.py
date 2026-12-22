# SPDX-License-Identifier: Apache-2.0
"""Presentation-format lexing shared by record text and zone files.

RFC 1035 section 5.1 defines one syntax for master files and, by
extension, for any single record written as text. :class:`Lexer` turns
it into *entries*: the tokens of one logical line, where parentheses
join physical lines, ``;`` starts a comment, and double quotes make one
token of text that may hold blanks and metacharacters.

Tokens keep their backslash escapes. A domain name and a character
string unescape differently (``\\.`` inside a name does not split a
label), so each consumer decodes its own tokens: :meth:`Name.from_text`
for names, :func:`decode_string` for character strings.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass

from .errors import TextError, ZoneSyntaxError

__all__ = [
    "MAX_TTL",
    "Entry",
    "Lexer",
    "Token",
    "decode_string",
    "parse_int",
    "parse_ttl",
    "quote_string",
    "tokenize",
]

# RFC 2181 section 8: TTLs are unsigned but limited to 2^31 - 1.
MAX_TTL = 0x7FFFFFFF


@dataclass(frozen=True, slots=True)
class Token:
    """One lexical token, escapes intact, without surrounding quotes."""

    text: str
    quoted: bool = False


@dataclass(frozen=True, slots=True)
class Entry:
    """The tokens of one logical line.

    ``indented`` is true when the line starts with a blank, which in a
    zone file means "same owner as the previous record".
    """

    tokens: tuple[Token, ...]
    line: int
    indented: bool


class Lexer:
    """Split presentation text into :class:`Entry` objects (module docs)."""

    def __init__(self, text: str, source: str = "<text>") -> None:
        self._text = text
        self._source = source

    def _error(self, line: int, message: str) -> ZoneSyntaxError:
        return ZoneSyntaxError(self._source, line, message)

    def _check_escape(self, i: int, line: int) -> None:
        # A backslash must escape a character on the same line; letting it
        # swallow the newline would silently merge two records.
        if i + 1 >= len(self._text) or self._text[i + 1] in "\r\n":
            raise self._error(line, "backslash at the end of a line")

    def __iter__(self) -> Iterator[Entry]:
        text = self._text
        n = len(text)
        i = 0
        line = 1
        tokens: list[Token] = []
        entry_line = 1
        indented = False
        depth = 0
        paren_line = 0
        at_line_start = True
        while i < n:
            ch = text[i]
            if at_line_start:
                at_line_start = False
                if depth == 0:
                    entry_line = line
                    indented = ch in " \t"
            if ch == "\n":
                line += 1
                i += 1
                at_line_start = True
                if depth == 0 and tokens:
                    yield Entry(tuple(tokens), entry_line, indented)
                    tokens = []
                continue
            if ch in " \t\r":
                i += 1
            elif ch == ";":
                while i < n and text[i] != "\n":
                    i += 1
            elif ch == "(":
                if depth == 0:
                    paren_line = line
                depth += 1
                i += 1
            elif ch == ")":
                if depth == 0:
                    raise self._error(line, "unbalanced ')'")
                depth -= 1
                i += 1
            elif ch == '"':
                start = i + 1
                i = start
                while True:
                    if i >= n or text[i] == "\n":
                        raise self._error(line, "unterminated quoted string")
                    if text[i] == "\\":
                        self._check_escape(i, line)
                        i += 2
                        continue
                    if text[i] == '"':
                        break
                    i += 1
                tokens.append(Token(text[start:i], quoted=True))
                i += 1
            else:
                start = i
                while i < n and text[i] not in ' \t\r\n;()"':
                    if text[i] == "\\":
                        self._check_escape(i, line)
                        i += 1
                    i += 1
                tokens.append(Token(text[start:i]))
        if depth:
            raise self._error(paren_line, "unbalanced '(' at end of input")
        if tokens:
            yield Entry(tuple(tokens), entry_line, indented)


def tokenize(text: str) -> list[Token]:
    """The tokens of ``text``, which must hold at most one logical line."""
    entries = list(Lexer(text))
    if len(entries) > 1:
        raise TextError("expected a single line of text")
    return list(entries[0].tokens) if entries else []


def decode_string(token: Token | str) -> bytes:
    """Unescape a character string (``\\X`` and ``\\DDD``) into bytes."""
    text = token.text if isinstance(token, Token) else token
    raw = text.encode("utf-8")
    out = bytearray()
    i = 0
    while i < len(raw):
        byte = raw[i]
        if byte != 0x5C:
            out.append(byte)
            i += 1
            continue
        if i + 1 >= len(raw):
            raise TextError(f"dangling escape in {text!r}")
        digits = raw[i + 1 : i + 4]
        if digits[:1].isdigit():
            if len(digits) != 3 or not digits.isdigit() or int(digits) > 255:
                raise TextError(f"bad \\DDD escape in {text!r}")
            out.append(int(digits))
            i += 4
        else:
            out.append(raw[i + 1])
            i += 2
    return bytes(out)


def quote_string(data: bytes) -> str:
    """A character string in double quotes, escaped so it lexes back."""
    out = ['"']
    for byte in data:
        if byte in (0x22, 0x5C):
            out.append("\\" + chr(byte))
        elif 0x20 <= byte <= 0x7E:
            out.append(chr(byte))
        else:
            out.append(f"\\{byte:03d}")
    out.append('"')
    return "".join(out)


def parse_int(token: Token | str, bits: int, what: str = "value") -> int:
    """A plain unsigned decimal of at most ``bits`` bits."""
    text = token.text if isinstance(token, Token) else token
    if not text.isascii() or not text.isdigit():
        raise TextError(f"{what} must be a number, got {text!r}")
    value = int(text)
    if value >= 1 << bits:
        raise TextError(f"{what} {value} does not fit in {bits} bits")
    return value


_TTL_UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}
_TTL_PART = re.compile(r"(\d+)([smhdw])", re.IGNORECASE)


def parse_ttl(token: Token | str) -> int:
    """A TTL in seconds: ``3600`` or BIND-style ``1h30m``, ``2w``."""
    text = token.text if isinstance(token, Token) else token
    if text.isascii() and text.isdigit():
        value = int(text)
    else:
        pos = 0
        value = 0
        for match in _TTL_PART.finditer(text):
            if match.start() != pos:
                break
            value += int(match.group(1)) * _TTL_UNITS[match.group(2).lower()]
            pos = match.end()
        if pos != len(text) or not text:
            raise TextError(f"invalid TTL {text!r}")
    if value > MAX_TTL:
        raise TextError(f"TTL {value} exceeds {MAX_TTL}")
    return value
