# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import fnmatch
import random
import time

import pytest

from shardnet.kv.glob import compile_glob, glob_match


@pytest.mark.parametrize(
    ("pattern", "subject", "expected"),
    [
        (b"*", b"", True),
        (b"*", b"anything", True),
        (b"h?llo", b"hello", True),
        (b"h?llo", b"hllo", False),
        (b"h*llo", b"hllo", True),
        (b"h*llo", b"heeeello", True),
        (b"h[ae]llo", b"hallo", True),
        (b"h[ae]llo", b"hillo", False),
        (b"h[^e]llo", b"hallo", True),
        (b"h[^e]llo", b"hello", False),
        (b"h[a-b]llo", b"hbllo", True),
        (b"h[b-a]llo", b"hallo", True),
        (b"h[a-b]llo", b"hcllo", False),
        (b"h\\*llo", b"h*llo", True),
        (b"h\\*llo", b"hello", False),
        (b"[\\]]", b"]", True),
        (b"a[bc", b"ab", True),
        (b"abc\\", b"abc\\", True),
        (b"user:*:name", b"user:42:name", True),
        (b"user:*:name", b"user:42:email", False),
        (b"**a**", b"xxaxx", True),
        (b"*.txt", b"a.txt.bak", False),
        (b"exact", b"exact", True),
        (b"exact", b"exactly", False),
        (b"", b"", True),
        (b"", b"x", False),
    ],
)
def test_patterns(pattern: bytes, subject: bytes, expected: bool) -> None:
    assert glob_match(pattern, subject) is expected


def test_nocase() -> None:
    assert glob_match(b"HeLLo*", b"hello world", nocase=True)
    assert glob_match(b"[A-C]x", b"bX", nocase=True)
    assert glob_match(b"plain", b"PLAIN", nocase=True)
    assert not glob_match(b"plain", b"PLAIN")


def test_compiled_predicate_is_reusable() -> None:
    match = compile_glob(b"k?y")
    assert [match(s) for s in (b"key", b"kay", b"keey")] == [True, True, False]


def test_agrees_with_fnmatch_on_random_inputs() -> None:
    # fnmatchcase has the same semantics for *, ? and simple classes.
    rng = random.Random(3)
    alphabet = "ab"
    for _ in range(2000):
        pattern = "".join(rng.choice("ab*?") for _ in range(rng.randint(0, 6)))
        subject = "".join(rng.choice(alphabet) for _ in range(rng.randint(0, 8)))
        expected = fnmatch.fnmatchcase(subject, pattern)
        assert glob_match(pattern.encode(), subject.encode()) is expected, (
            pattern,
            subject,
        )


def test_pathological_pattern_is_fast() -> None:
    pattern = b"*a" * 20 + b"*b"
    subject = b"a" * 5000
    start = time.perf_counter()
    assert not glob_match(pattern, subject)
    assert time.perf_counter() - start < 2.0
