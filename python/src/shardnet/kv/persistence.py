# SPDX-License-Identifier: Apache-2.0
"""Durability: snapshots and the append-only file.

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

BGREWRITEAOF compacts the log the same way BGSAVE snapshots: a
:class:`~shardnet.kv.snapshot.SnapshotJob` in AOF format writes the
point-in-time dataset to a temporary file while the live AOF keeps
growing, and every write logged meanwhile is also kept in a bounded
rewrite buffer. Once the base is written the buffer is appended, mostly
from a worker thread, the last few commands synchronously, and the file
is renamed over the old AOF with nothing in between: no write can fall
into the gap.

With ``appendonly`` the persistence layer is also an engine propagator
feeding :class:`~shardnet.kv.aof.AofWriter`. At startup an existing AOF
wins over the snapshot, as it is the more recent record; when the AOF
is enabled but missing, the snapshot is loaded and a fresh AOF is
written from it, so turning the AOF on never starts from an empty
dataset. A failed AOF write makes the server refuse writes with
``-MISCONF`` until a retry from the cron succeeds: acknowledging writes
that cannot be logged would silently lose them.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import time
from pathlib import Path
from typing import TYPE_CHECKING, Final

from shardnet.common.log import get_logger

from .aof import AofFormat, AofWriter, load_aof
from .resp import ReplyError
from .snapshot import (
    BinaryFormat,
    LoadResult,
    SnapshotJob,
    SnapshotWriter,
    fsync_dir,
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
REWRITE_IN_PROGRESS: Final = (
    "ERR Background append only file rewriting already in progress"
)
# Writes buffered during a rewrite before it is abandoned instead.
REWRITE_BUFFER_LIMIT: Final = 64 * 1024 * 1024
# Buffered bytes below which the rest is written synchronously at the swap.
REWRITE_SYNC_TAIL: Final = 1024 * 1024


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
        # Overrides the save points' say on saving at shutdown (SHUTDOWN
        # SAVE / NOSAVE); None leaves it to the configuration.
        self.final_save: bool | None = None
        self.aof: AofWriter | None = None
        # Why the last AOF write failed; empty while writes succeed.
        self.aof_error = ""
        self.aof_base_size = 0
        self._fsync: asyncio.Future[None] | None = None
        self.aof_rewrites = 0
        self.last_rewrite_ok = True
        self._rewrite: asyncio.Task[None] | None = None
        # Writes logged since the running rewrite began; None when idle.
        self._rewrite_diff: list[tuple[int, list[list[bytes]]]] | None = None
        self._rewrite_diff_size = 0
        self._rewrite_cancel = ""

    @property
    def snapshot_path(self) -> Path:
        cfg = self.engine.config
        return Path(cfg.dir) / cfg.dbfilename

    @property
    def aof_path(self) -> Path:
        cfg = self.engine.config
        return Path(cfg.dir) / cfg.appendfilename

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

    # -- startup --------------------------------------------------------------

    def start(self) -> None:
        """Load the dataset and open the AOF; call once, before serving."""
        cfg = self.engine.config
        Path(cfg.dir).mkdir(parents=True, exist_ok=True)
        if cfg.appendonly and self.aof_path.exists():
            started = time.monotonic()
            result = load_aof(
                self.aof_path, self.engine, allow_truncated=cfg.aof_load_truncated
            )
            # Replaying is not client activity.
            self.engine.reset_stats()
            self.dirty_at_save = self.engine.keyspace.dirty
            log.info(
                "replayed %d commands from %s in %.3fs",
                result.commands,
                self.aof_path,
                time.monotonic() - started,
            )
            self.aof = AofWriter(self.aof_path)
            self.aof_base_size = self.aof.size
        else:
            self.load()
            if cfg.appendonly:
                self.create_aof()
        self.engine.propagators.append(self.feed)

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

    async def wait_rewrite(self) -> None:
        """Wait for the running AOF rewrite, if any, to finish."""
        task = self._rewrite
        if task is not None:
            await asyncio.shield(task)

    async def wait_bgsave(self) -> None:
        """Wait for the running background save, if any, to finish."""
        task = self._bgsave
        if task is not None:
            await asyncio.shield(task)

    # -- append-only file -----------------------------------------------------

    def create_aof(self) -> None:
        """Write the dataset as a new AOF, in the foreground, and append to it."""
        path = self.aof_path
        job = SnapshotJob(self.engine.keyspace, AofFormat())
        tmp = path.with_name(f"temp-{os.getpid()}-{path.name}")
        try:
            with tmp.open("wb") as f:
                while not job.done:
                    f.write(job.step(1024))
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
        fsync_dir(path.parent)
        self.aof = AofWriter(path, db=job.last_selected)
        self.aof_base_size = self.aof.size

    def feed(self, db_index: int, commands: list[list[bytes]]) -> None:
        """Engine propagator: queue logged writes for the AOF."""
        if self.aof is not None:
            self.aof.feed(db_index, commands)
        if self._rewrite_diff is not None:
            self._rewrite_diff.append((db_index, commands))
            self._rewrite_diff_size += sum(len(a) for c in commands for a in c)

    @property
    def rewrite_in_progress(self) -> bool:
        return self._rewrite is not None

    def start_rewrite(self) -> None:
        """Begin BGREWRITEAOF; needs a running event loop."""
        if self._rewrite is not None:
            raise ReplyError(REWRITE_IN_PROGRESS)
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            raise ReplyError("ERR AOF rewrites need a running event loop") from None
        path = self.aof_path
        tmp = path.with_name(f"temp-rewrite-{os.getpid()}-{path.name}")
        try:
            tmp.write_bytes(b"")
            new = AofWriter(tmp)
        except OSError as e:
            self.last_rewrite_ok = False
            raise ReplyError(f"ERR Can't start the AOF rewrite: {e.strerror}") from e
        job = SnapshotJob(self.engine.keyspace, AofFormat())
        self.jobs.append(job)
        self._rewrite_diff = []
        self._rewrite_diff_size = 0
        self._rewrite_cancel = ""
        self._rewrite = loop.create_task(self._run_rewrite(job, new), name="kv-aofrw")

    def _rewrite_stop_reason(self) -> str:
        if self._stopping:
            return "shutting down"
        if self._rewrite_cancel:
            return self._rewrite_cancel
        if self._rewrite_diff_size > REWRITE_BUFFER_LIMIT:
            return "too many writes during the rewrite"
        return ""

    def _drain_diff(self, new: AofWriter) -> None:
        for db, commands in self._rewrite_diff or ():
            new.feed(db, commands)
        self._rewrite_diff = []
        self._rewrite_diff_size = 0

    async def _run_rewrite(self, job: SnapshotJob, new: AofWriter) -> None:
        started = time.monotonic()
        ok = False
        try:
            while not job.done and not self._rewrite_stop_reason():
                new.append(job.step(BGSAVE_CHUNK_KEYS))
                await asyncio.to_thread(new.write)
            new.db = job.last_selected
            # Catch up with the writes made meanwhile, off the event loop
            # while there are many of them.
            while (
                self._rewrite_diff_size > REWRITE_SYNC_TAIL
                and not self._rewrite_stop_reason()
            ):
                self._drain_diff(new)
                await asyncio.to_thread(new.write)
            if not (reason := self._rewrite_stop_reason()):
                await asyncio.to_thread(new.fsync)
                reason = self._rewrite_stop_reason()
            if reason:
                log.warning("AOF rewrite abandoned: %s", reason)
            else:
                # Nothing awaits from here to the swap, so no write can land
                # between the last drain and the switch to the new file.
                self._drain_diff(new)
                new.write()
                self._swap(new)
                ok = True
                log.info(
                    "AOF rewritten in %.3fs: %d bytes",
                    time.monotonic() - started,
                    new.size,
                )
        except OSError as e:
            log.warning("AOF rewrite failed: %s", e)
        finally:
            self.jobs.remove(job)
            self._rewrite = None
            self._rewrite_diff = None
            self._rewrite_diff_size = 0
            if not ok:
                new.close()
                new.path.unlink(missing_ok=True)
        self.last_rewrite_ok = ok

    def _swap(self, new: AofWriter) -> None:
        path = self.aof_path
        os.replace(new.path, path)
        fsync_dir(path.parent)
        new.path = path
        # The tail written at the swap has not been fsynced yet.
        new.unsynced = True
        self.aof_rewrites += 1
        old = self.aof
        if self.engine.config.appendonly:
            self.aof = new
            self.aof_base_size = new.size
        else:
            # BGREWRITEAOF with the AOF off only leaves the file behind.
            new.close()
        if old is not None:
            # Its buffered writes are in the new file already.
            self._close_later(old)

    def _close_later(self, aof: AofWriter) -> None:
        """Close ``aof`` once no background fsync can still be using it."""
        if self._fsync is not None:
            self._fsync.add_done_callback(lambda _: aof.close())
        else:
            aof.close()

    def appendonly_changed(self) -> None:
        """CONFIG SET appendonly: start or stop logging."""
        if self.engine.config.appendonly:
            if self.aof is None and self._rewrite is None:
                try:
                    self.start_rewrite()
                except ReplyError:
                    # No event loop (embedded use): write it in the foreground.
                    self.create_aof()
            return
        if self._rewrite is not None:
            self._rewrite_cancel = "appendonly was turned off"
        aof = self.aof
        if aof is not None:
            self.flush_aof()
            self.aof = None
            with contextlib.suppress(OSError):
                aof.fsync()
            self._close_later(aof)

    def flush_aof(self) -> None:
        """Write buffered AOF data, and fsync it under ``appendfsync always``."""
        aof = self.aof
        if aof is None or not aof.pending:
            return
        try:
            aof.write()
            if self.engine.config.appendfsync == "always":
                aof.fsync()
        except OSError as e:
            if not self.aof_error:
                log.warning("writing %s failed: %s", aof.path, e)
            self.aof_error = e.strerror or str(e)
            return
        if self.aof_error:
            log.info("writing %s works again", aof.path)
            self.aof_error = ""

    def _fsync_in_background(self, aof: AofWriter) -> None:
        if self._fsync is not None:
            return  # The disk is slow; never queue a second one behind it.
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            aof.fsync()
            return
        self._fsync = loop.run_in_executor(None, aof.fsync)
        self._fsync.add_done_callback(self._fsync_done)

    def _fsync_done(self, fut: asyncio.Future[None]) -> None:
        self._fsync = None
        if not fut.cancelled() and (e := fut.exception()) is not None:
            log.warning("fsync of the AOF failed: %s", e)

    def _aof_cron(self) -> None:
        aof = self.aof
        if aof is None:
            return
        # Retries after a failure, and writes DELs from active expiry.
        self.flush_aof()
        if (
            self.engine.config.appendfsync == "everysec"
            and aof.unsynced
            and time.monotonic() - aof.last_fsync >= 1.0
        ):
            self._fsync_in_background(aof)
        cfg = self.engine.config
        if (
            cfg.auto_aof_rewrite_percentage
            and self._rewrite is None
            and not self._stopping
            and aof.size >= cfg.auto_aof_rewrite_min_size
        ):
            base = max(self.aof_base_size, 1)
            growth = (aof.size - base) * 100 // base
            if growth >= cfg.auto_aof_rewrite_percentage:
                log.info("AOF grew %d%% since its last rewrite: rewriting", growth)
                with contextlib.suppress(ReplyError):
                    self.start_rewrite()

    async def _close_aof(self) -> None:
        aof = self.aof
        if aof is None:
            return
        if self._fsync is not None:
            await asyncio.wait([self._fsync])
        self.flush_aof()
        try:
            aof.fsync()
        except OSError as e:
            log.warning("final fsync of %s failed: %s", aof.path, e)
        aof.close()
        self.aof = None

    # -- scheduling -----------------------------------------------------------

    def cron(self) -> None:
        """AOF writes and fsyncs, and BGSAVE when a save point is reached."""
        self._aof_cron()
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
        """Stop background work, sync the AOF and save if so configured."""
        self._stopping = True
        await self.wait_bgsave()
        await self.wait_rewrite()
        await self._close_aof()
        final_save = self.final_save
        if final_save is None:
            final_save = bool(self.engine.config.save_points)
        if final_save:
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
            ("aof_enabled", int(self.aof is not None)),
            ("aof_rewrite_in_progress", int(self.rewrite_in_progress)),
            ("aof_rewrites", self.aof_rewrites),
            ("aof_last_bgrewrite_status", "ok" if self.last_rewrite_ok else "err"),
            ("aof_last_write_status", "err" if self.aof_error else "ok"),
            ("aof_current_size", self.aof.size if self.aof else 0),
            ("aof_base_size", self.aof_base_size),
            ("aof_buffer_length", self.aof.pending if self.aof else 0),
        ]
