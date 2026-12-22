# SPDX-License-Identifier: Apache-2.0
"""Persistence commands: SAVE, BGSAVE, LASTSAVE and BGREWRITEAOF."""

from __future__ import annotations

from typing import Any

from ..errors import SYNTAX
from ..registry import command
from ..resp import OK, ReplyError, SimpleString
from ..session import Session


@command("save", 1, "admin nomulti")
def save(s: Session, argv: list[bytes]) -> Any:
    s.engine.persistence.save()
    return OK


@command("bgsave", -1, "admin")
def bgsave(s: Session, argv: list[bytes]) -> Any:
    # SCHEDULE exists for saves that must wait for an AOF rewrite; ours
    # can run side by side, so it just starts the save.
    if len(argv) > 2 or (len(argv) == 2 and argv[1].upper() != b"SCHEDULE"):
        raise ReplyError(SYNTAX)
    s.engine.persistence.start_bgsave()
    return SimpleString(b"Background saving started")


@command("lastsave", 1, "fast")
def lastsave(s: Session, argv: list[bytes]) -> Any:
    return s.engine.persistence.lastsave


@command("bgrewriteaof", 1, "admin")
def bgrewriteaof(s: Session, argv: list[bytes]) -> Any:
    s.engine.persistence.start_rewrite()
    return SimpleString(b"Background append only file rewriting started")
