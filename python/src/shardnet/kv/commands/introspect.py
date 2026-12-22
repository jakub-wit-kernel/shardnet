# SPDX-License-Identifier: Apache-2.0
"""Per-key introspection: OBJECT and MEMORY USAGE.

OBJECT ENCODING names the structure that actually holds the value here,
which is not always what Redis would report: there are no compact
listpack encodings, so a small hash is still a ``hashtable``. Strings
that read as integers report ``int`` because clients use that to tell
counters from blobs.
"""

from __future__ import annotations

from collections import deque
from typing import Any

from ..containers import HashValue, SetValue
from ..db import Value, estimate_memory
from ..errors import SYNTAX, parse_int
from ..registry import command
from ..resp import ReplyError
from ..session import Session

_ENCODINGS: dict[type[Any], str] = {
    deque: "quicklist",
    HashValue: "hashtable",
    SetValue: "hashtable",
}


def encoding(value: Value) -> str:
    if isinstance(value, bytes):
        try:
            parse_int(value)
        except ReplyError:
            return "embstr" if len(value) <= 44 else "raw"
        return "int"
    return _ENCODINGS.get(type(value), "skiplist")


@command("object", -2, "readonly", keys=(2, 2, 1))
def object_(s: Session, argv: list[bytes]) -> Any:
    sub = argv[1].upper()
    if len(argv) != 3 or sub not in (b"ENCODING", b"IDLETIME", b"FREQ", b"REFCOUNT"):
        name = argv[1].decode("utf-8", "replace")
        raise ReplyError(
            f"ERR unknown subcommand or wrong number of arguments for '{name}'"
        )
    entry = s.db.lookup(argv[2], touch=False)
    if entry is None:
        return None
    if sub == b"ENCODING":
        return encoding(entry.value).encode()
    if sub == b"IDLETIME":
        return max(0, s.engine.keyspace.now() - entry.lru) // 1000
    if sub == b"FREQ":
        raise ReplyError(
            "ERR An LFU maxmemory policy is not selected, access frequency not tracked."
        )
    return 1


@command("memory", -2, "readonly")
def memory(s: Session, argv: list[bytes]) -> Any:
    sub = argv[1].upper()
    if sub == b"USAGE" and len(argv) in (3, 5):
        # The estimate always samples a few elements; SAMPLES is only checked.
        if len(argv) == 5 and (argv[3].upper() != b"SAMPLES" or parse_int(argv[4]) < 0):
            raise ReplyError(SYNTAX)
        entry = s.db.lookup(argv[2], touch=False)
        if entry is None:
            return None
        return estimate_memory(argv[2], entry.value)
    name = argv[1].decode("utf-8", "replace")
    raise ReplyError(
        f"ERR unknown subcommand or wrong number of arguments for '{name}'"
    )
