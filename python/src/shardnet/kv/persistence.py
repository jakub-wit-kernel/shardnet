# SPDX-License-Identifier: Apache-2.0
"""Durability: snapshots on demand, on schedule and at shutdown.

SAVE writes a snapshot in the foreground. BGSAVE runs a
:class:`~shardnet.kv.snapshot.SnapshotJob` as an asyncio task:
serialization happens on the event loop between commands, a bounded
chunk at a time, while the blocking file writes and the final fsync run
in a worker thread. Only one chunk is in flight, so a slow disk slows
the save down instead of making it buffer the dataset.

The engine routes its ``before_write`` and ``flushed`` events to every
running job, which is what makes a background save a consistent point
in time.

``save`` points trigger BGSAVE from the cron once enough changes are old
enough, and a server with save points configured saves once more when
it shuts down, as Redis does.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from pathlib import Path
from typing import TYPE_CHECKING, Final

from shardnet.common.log import get_logger

from .resp import ReplyError
from .snapshot import (
    BinaryFormat,
    LoadResult,
    SnapshotJob,
    SnapshotWriter,
    load_snapshot,
    save_snapshot,
    snapshot_aux,
)

if TYPE_CHECKING:
    from .engine import Engine

__all__ = ["Persistence"]

log = get_logger("kv")

# Keys serialized per event-loop turn by a background save.
BGSAVE_CHUNK_KEYS: Final = 256

BGSAVE_IN_PROGRESS: Final = "ERR Background save already in progress"


class Persistence:
    """Snapshot state and jobs for one engine."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine
        # Jobs that need the keyspace's before-write events.
        self.jobs: list[SnapshotJob] = []
        self.lastsave = int(time.time())
        self.dirty_at_save = 0
        self.saves = 0
        self.last_bgsave_ok = True
        self.last_bgsave_seconds = -1
        self._bgsave: asyncio.Task[None] | None = None
        self._stopping = False

    @property
    def snapshot_path(self) -> Path:
        cfg = self.engine.config
        return Path(cfg.dir) / cfg.dbfilename

    @property
    def bgsave_in_progress(self) -> bool:
        return self._bgsave is not None

    @property
    def changes_since_save(self) -> int:
        return self.engine.keyspace.dirty - self.dirty_at_save

    # -- keyspace events ----------------------------------------------------

    def before_write(self, db_index: int, key: bytes) -> None:
        for job in self.jobs:
            job.preserve(db_index, key)

    def flushed(self, db_index: int) -> None:
        for job in self.jobs:
            job.preserve_db(db_index)

    # -- loading --------------------------------------------------------------

    def load(self) -> LoadResult | None:
        """Load the snapshot at startup, if there is one."""
        path = self.snapshot_path
        if not path.exists():
            return None
        started = time.monotonic()
        result = load_snapshot(path, self.engine.keyspace)
        self.dirty_at_save = self.engine.keyspace.dirty
        log.info(
            "loaded %d keys from %s in %.3fs (%d already expired)",
            result.keys,
            path,
            time.monotonic() - started,
            result.expired,
        )
        return result

    # -- saving -------------------------------------------------------------

    def save(self) -> None:
        """Snapshot in the foreground (SAVE, shutdown)."""
        if self.bgsave_in_progress:
            raise ReplyError(BGSAVE_IN_PROGRESS)
        dirty = self.engine.keyspace.dirty
        try:
            keys = save_snapshot(self.engine.keyspace, self.snapshot_path)
        except OSError as e:
            log.warning("snapshot to %s failed: %s", self.snapshot_path, e)
            raise ReplyError(
                "ERR Failed to save the snapshot; see the server log"
            ) from e
        self._saved(dirty)
        log.info("saved %d keys to %s", keys, self.snapshot_path)

    def _saved(self, dirty: int) -> None:
        self.dirty_at_save = dirty
        self.lastsave = int(time.time())
        self.saves += 1

    def start_bgsave(self) -> None:
        """Begin a background save; needs a running event loop."""
        if self.bgsave_in_progress:
            raise ReplyError(BGSAVE_IN_PROGRESS)
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            raise ReplyError("ERR Background saves need a running event loop") from None
        fmt = BinaryFormat()
        job = SnapshotJob(self.engine.keyspace, fmt)
        try:
            writer = SnapshotWriter(self.snapshot_path)
        except OSError as e:
            self.last_bgsave_ok = False
            raise ReplyError(f"ERR Background save failed: {e.strerror}") from e
        header = fmt.header(snapshot_aux(self.engine.keyspace))
        self.jobs.append(job)
        self._bgsave = loop.create_task(
            self._run_bgsave(job, writer, header), name="kv-bgsave"
        )

    async def _run_bgsave(
        self, job: SnapshotJob, writer: SnapshotWriter, header: bytes
    ) -> None:
        started = time.monotonic()
        dirty = self.engine.keyspace.dirty
        ok = False
        try:
            await asyncio.to_thread(writer.write, header)
            while not job.done and not self._stopping:
                chunk = job.step(BGSAVE_CHUNK_KEYS)
                if chunk:
                    await asyncio.to_thread(writer.write, chunk)
            if job.done:
                await asyncio.to_thread(writer.commit)
                ok = True
            else:
                log.info("background save abandoned at shutdown")
        except OSError as e:
            log.warning("background save to %s failed: %s", writer.path, e)
        finally:
            self.jobs.remove(job)
            self._bgsave = None
            if not ok:
                writer.abort()
        self.last_bgsave_ok = ok
        self.last_bgsave_seconds = round(time.monotonic() - started)
        if ok:
            self._saved(dirty)
            log.info(
                "background save of %d keys done (%d captured early)",
                job.keys_written,
                job.keys_preserved,
            )

    async def wait_bgsave(self) -> None:
        """Wait for the running background save, if any, to finish."""
        task = self._bgsave
        if task is not None:
            await asyncio.shield(task)

    # -- scheduling -----------------------------------------------------------

    def cron(self) -> None:
        """Start a BGSAVE when a save point is reached."""
        if self.bgsave_in_progress or self._stopping:
            return
        changes = self.changes_since_save
        if not changes:
            return
        elapsed = time.time() - self.lastsave
        for seconds, needed in self.engine.config.save_points:
            if changes >= needed and elapsed >= seconds:
                log.info("%d changes in %d seconds: saving", changes, seconds)
                try:
                    self.start_bgsave()
                except ReplyError as e:
                    log.warning("scheduled save failed: %s", e.message)
                return

    async def shutdown(self) -> None:
        """Stop background work, then save if save points are configured."""
        self._stopping = True
        await self.wait_bgsave()
        if self.engine.config.save_points:
            # A failure is already logged; shut down regardless, as Redis does
            # when asked to.
            with contextlib.suppress(ReplyError):
                self.save()

    def info(self) -> list[tuple[str, object]]:
        return [
            ("loading", 0),
            ("rdb_changes_since_last_save", self.changes_since_save),
            ("rdb_bgsave_in_progress", int(self.bgsave_in_progress)),
            ("rdb_last_save_time", self.lastsave),
            ("rdb_last_bgsave_status", "ok" if self.last_bgsave_ok else "err"),
            ("rdb_last_bgsave_time_sec", self.last_bgsave_seconds),
            ("rdb_saves", self.saves),
        ]
