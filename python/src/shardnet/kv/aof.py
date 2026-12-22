# SPDX-License-Identifier: Apache-2.0
"""The append-only file: a log of write commands in request format.

The AOF is a plain sequence of RESP arrays, exactly what a client would
send: ``redis-cli --pipe`` can replay it. The engine hands every write to
:class:`AofWriter` in a deterministic form (absolute expiry times, the
element a random pop actually removed), so replaying the log rebuilds
the same dataset no matter when it runs. A ``SELECT`` is written
whenever the database changes and transactions are wrapped in
MULTI/EXEC.

Writes are buffered while a batch of commands runs and written before
any reply to that batch leaves the server, so a client never sees an
acknowledgement for a write the log has not received. ``appendfsync``
decides when the data also reaches the disk: after every batch
(``always``), once a second from a worker thread (``everysec``), or
when the OS decides (``no``).

Loading replays the file through the engine. A crash can leave a
partial command at the end; with ``aof-load-truncated`` the file is cut
back to the last complete command (or to before an unfinished MULTI)
and loading succeeds, otherwise the server refuses to start. Damage
anywhere else is always fatal: silently skipping the middle of a log
would resurrect a state that never existed.
"""

from __future__ import annotations

import os
import time
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Final

from shardnet.common.errors import ProtocolError, ShardnetError
from shardnet.common.log import get_logger

from .containers import HashValue, SetValue
from .db import Value
from .parser import NEED_MORE, RespParser
from .resp import ReplyError, encode_command, format_double
from .session import Session

if TYPE_CHECKING:
    from .engine import Engine

__all__ = ["AofError", "AofFormat", "AofLoadResult", "AofWriter", "load_aof"]

log = get_logger("kv")

# Elements per command when a rewrite rebuilds a large container, so no
# single replayed command is huge.
ITEMS_PER_COMMAND: Final = 64
_READ_SIZE: Final = 1 << 20


class AofError(ShardnetError):
    """The append-only file cannot be loaded."""


def _chunks(items: list[bytes]) -> list[list[bytes]]:
    return [
        items[i : i + ITEMS_PER_COMMAND]
        for i in range(0, len(items), ITEMS_PER_COMMAND)
    ]


class AofFormat:
    """Serialize keys as the shortest commands that recreate them.

    Used by the rewrite, through :class:`~shardnet.kv.snapshot.SnapshotJob`.
    """

    def select(self, db: int) -> bytes:
        return encode_command(b"SELECT", db)

    def entry(self, key: bytes, value: Value, expire_ms: int | None) -> bytes:
        if isinstance(value, bytes):
            out = [encode_command(b"SET", key, value)]
        elif isinstance(value, deque):
            out = [encode_command(b"RPUSH", key, *c) for c in _chunks(list(value))]
        elif isinstance(value, HashValue):
            flat = [x for pair in value.items() for x in pair]
            out = [encode_command(b"HSET", key, *c) for c in _chunks(flat)]
        elif isinstance(value, SetValue):
            out = [encode_command(b"SADD", key, *c) for c in _chunks(list(value))]
        else:
            flat = []
            for node in value.sl:
                flat += [format_double(node.score), node.member]
            out = [encode_command(b"ZADD", key, *c) for c in _chunks(flat)]
        if expire_ms is not None:
            out.append(encode_command(b"PEXPIREAT", key, expire_ms))
        return b"".join(out)


class AofWriter:
    """Buffered appends to an open AOF.

    ``db`` is the database the file's last SELECT chose, when known, so a
    writer reopened after a rewrite does not repeat it.
    """

    def __init__(self, path: Path, *, db: int = -1) -> None:
        self.path = path
        self.fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        self.size = os.fstat(self.fd).st_size
        self.db = db
        self._buf = bytearray()
        # Written to the OS but maybe not yet to the disk.
        self.unsynced = False
        self.last_fsync = time.monotonic()

    @property
    def pending(self) -> int:
        """Bytes buffered but not yet written."""
        return len(self._buf)

    def append(self, data: bytes) -> None:
        """Buffer already-encoded commands (a rewrite's base)."""
        self._buf += data

    def feed(self, db: int, commands: list[list[bytes]]) -> None:
        if db != self.db:
            self._buf += encode_command(b"SELECT", db)
            self.db = db
        for argv in commands:
            self._buf += encode_command(*argv)

    def write(self) -> None:
        """Write the buffer to the file; on OSError the unwritten rest stays."""
        data = bytes(self._buf)
        self._buf.clear()
        done = 0
        try:
            while done < len(data):
                done += os.write(self.fd, data[done:])
        finally:
            if done < len(data):
                self._buf[:0] = data[done:]
            self.size += done
            if done:
                self.unsynced = True

    def fsync(self) -> None:
        """Flush written data to disk; may run in a worker thread."""
        # Cleared first: a write that lands during the fsync sets it again.
        self.unsynced = False
        self.last_fsync = time.monotonic()
        os.fsync(self.fd)

    def close(self) -> None:
        os.close(self.fd)


@dataclass(slots=True)
class AofLoadResult:
    commands: int = 0
    truncated_bytes: int = 0


def load_aof(path: Path, engine: Engine, *, allow_truncated: bool) -> AofLoadResult:
    """Replay ``path`` into ``engine``'s keyspace.

    Must run before anything is attached to ``engine.propagators``, or
    the replayed commands would be logged again.
    """
    session = Session(engine, 0, addr="aof")
    session.authenticated = True
    parser = RespParser(requests=True, max_bulk_len=engine.config.proto_max_bulk_len)
    result = AofLoadResult()
    fed = 0
    good = 0  # offset just past the last complete command
    multi_at = 0  # offset of an unfinished MULTI
    engine.loading = True
    try:
        with path.open("rb") as f:
            while chunk := f.read(_READ_SIZE):
                fed += len(chunk)
                parser.feed(chunk)
                while True:
                    try:
                        argv = parser.gets()
                    except ProtocolError as e:
                        raise AofError(
                            f"{path}: bad file format near offset {good}: {e}"
                        ) from None
                    if argv is NEED_MORE:
                        break
                    if not argv:
                        continue
                    if argv[0].lower() == b"multi":
                        multi_at = good
                    good = fed - parser.buffered
                    _replay(engine, session, argv, path, good)
                    result.commands += 1
    finally:
        engine.loading = False
    end = multi_at if session.multi is not None else good
    if end < fed:
        if not allow_truncated:
            raise AofError(
                f"{path} ends with an incomplete command; set aof-load-truncated "
                "to yes to load it anyway"
            )
        log.warning(
            "%s: discarding %d bytes of incomplete command at the end",
            path,
            fed - end,
        )
        os.truncate(path, end)
        result.truncated_bytes = fed - end
    return result


def _replay(
    engine: Engine, session: Session, argv: list[bytes], path: Path, offset: int
) -> None:
    if engine.lookup(argv) is None:
        name = argv[0].decode("utf-8", "replace")
        raise AofError(f"{path}: unknown command {name!r} before offset {offset}")
    reply = engine.execute(session, argv)
    if isinstance(reply, ReplyError):
        # Only successful writes are logged, so this is a hand-edited
        # file. Like Redis, carry on: the command had no effect.
        log.warning("%s: %r failed on replay: %s", path, argv[0], reply.message)
