# SPDX-License-Identifier: Apache-2.0
"""Redis glob patterns: ``*``, ``?``, ``[abc]``, ``[^a-z]`` and ``\\`` escapes.

Patterns are compiled once into a token list (and cached), then matched
with the classic greedy algorithm that remembers only the most recent
``*``. Because a star matches any run of bytes, backtracking to the last
one is sufficient, so matching is O(len(pattern) * len(subject)) in the
worst case. A naive recursive matcher is exponential on patterns such as
``*a*a*a*a*b`` that a client fully controls.
"""

from __future__ import annotations

import functools
from collections.abc import Callable
from typing import Final

__all__ = ["compile_glob", "glob_match"]

_STAR: Final = -1
_ANY: Final = -2
_SPECIAL: Final = frozenset(b"*?[\\")


class _Class:
    __slots__ = ("members", "negate")

    def __init__(self, members: frozenset[int], negate: bool) -> None:
        self.members = members
        self.negate = negate

    def matches(self, byte: int) -> bool:
        return (byte in self.members) != self.negate


_Token = int | _Class


def _fold(byte: int) -> int:
    return byte + 32 if 65 <= byte <= 90 else byte


def _parse_class(pattern: bytes, i: int, nocase: bool) -> tuple[_Class, int]:
    """Parse ``[...]`` starting after the ``[``; return the class and next index.

    As in Redis, a class left open at the end of the pattern is closed there.
    """
    negate = i < len(pattern) and pattern[i] == ord("^")
    if negate:
        i += 1
    members: set[int] = set()
    while i < len(pattern) and pattern[i] != ord("]"):
        c = pattern[i]
        if c == ord("\\") and i + 1 < len(pattern):
            members.add(pattern[i + 1])
            i += 2
        elif i + 2 < len(pattern) and pattern[i + 1] == ord("-"):
            lo, hi = sorted((c, pattern[i + 2]))
            members.update(range(lo, hi + 1))
            i += 3
        else:
            members.add(c)
            i += 1
    if nocase:
        members.update({_fold(m) for m in members})
    return _Class(frozenset(members), negate), i + 1


@functools.lru_cache(maxsize=256)
def _tokens(pattern: bytes, nocase: bool) -> tuple[_Token, ...]:
    tokens: list[_Token] = []
    i = 0
    while i < len(pattern):
        c = pattern[i]
        if c == ord("*"):
            if not tokens or tokens[-1] != _STAR:
                tokens.append(_STAR)
            i += 1
        elif c == ord("?"):
            tokens.append(_ANY)
            i += 1
        elif c == ord("["):
            cls, i = _parse_class(pattern, i + 1, nocase)
            tokens.append(cls)
        else:
            if c == ord("\\") and i + 1 < len(pattern):
                i += 1
                c = pattern[i]
            tokens.append(_fold(c) if nocase else c)
            i += 1
    return tuple(tokens)


def _token_matches(token: _Token, byte: int) -> bool:
    if isinstance(token, _Class):
        return token.matches(byte)
    return token in (_ANY, byte)


def _match_tokens(tokens: tuple[_Token, ...], subject: bytes) -> bool:
    t = s = 0
    star_t = star_s = -1
    while s < len(subject):
        if t < len(tokens) and tokens[t] == _STAR:
            star_t, star_s = t, s
            t += 1
        elif t < len(tokens) and _token_matches(tokens[t], subject[s]):
            t += 1
            s += 1
        elif star_t >= 0:
            # Let the last star swallow one more byte and retry from there.
            star_s += 1
            s = star_s
            t = star_t + 1
        else:
            return False
    while t < len(tokens) and tokens[t] == _STAR:
        t += 1
    return t == len(tokens)


def glob_match(pattern: bytes, subject: bytes, *, nocase: bool = False) -> bool:
    """True when ``subject`` matches the glob ``pattern``."""
    return compile_glob(pattern, nocase=nocase)(subject)


def compile_glob(pattern: bytes, *, nocase: bool = False) -> Callable[[bytes], bool]:
    """A predicate for ``pattern``, with fast paths for the common shapes."""
    if pattern == b"*":
        return lambda _subject: True
    if not nocase and not _SPECIAL.intersection(pattern):
        return lambda subject: subject == pattern
    tokens = _tokens(pattern, nocase)
    if nocase:
        return lambda subject: _match_tokens(tokens, subject.lower())
    return lambda subject: _match_tokens(tokens, subject)
