# SPDX-License-Identifier: Apache-2.0
"""The command engine: dispatch, cross-cutting rules and side effects.

:meth:`Engine.execute` takes one parsed command for one session and
returns its reply. Everything that is not specific to one command lives
here, in the order Redis applies it: lookup and arity, authentication,
the RESP2 subscribed-state subset, MULTI queueing, then the call itself.

A call runs with the keyspace clock frozen, so one command sees one
instant. Afterwards the memory estimate of touched keys is settled and,
if the command changed anything, it is handed to the propagators (the
append-only file) either verbatim or in the deterministic form the
handler asked for: ``SET k v EX 10`` is logged with an absolute expiry
so replaying the log later gives the same result.

The engine knows nothing about sockets; the network layer feeds it.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from shardnet.common.log import get_logger

from . import commands as _commands  # noqa: F401  (registers every command)
from .blocking import BlockingManager
from .config import KVConfig
from .db import Clock, Database, Keyspace, KeyspaceEvents
from .errors import arity_error
from .evict import Evictor
from .expire import ActiveExpirer
from .persistence import Persistence
from .pubsub import PubSubHub
from .registry import COMMANDS, CommandSpec
from .resp import ReplyError, SimpleString
from .session import Session

__all__ = ["CommandStats", "Engine"]

log = get_logger("kv")

QUEUED = SimpleString(b"QUEUED")

Propagator = Callable[[int, list[list[bytes]]], None]


@dataclass(slots=True)
class CommandStats:
    calls: int = 0
    failed: int = 0
    usec: int = 0


@dataclass(slots=True)
class EngineStats:
    connections_received: int = 0
    connections_rejected: int = 0
    output_limit_disconnects: int = 0
    query_limit_disconnects: int = 0
    commands_processed: int = 0
    errors: int = 0
    per_command: dict[str, CommandStats] = field(default_factory=dict)


def _unknown_command(argv: list[bytes]) -> ReplyError:
    args = ""
    for arg in argv[1:]:
        if len(args) >= 128:
            break
        text = arg.decode("utf-8", "replace")[: 128 - len(args)]
        args += f"'{text}' "
    name = argv[0].decode("utf-8", "replace")[:128]
    return ReplyError(f"ERR unknown command '{name}', with args beginning with: {args}")


class Engine(KeyspaceEvents):
    """Executes commands against the keyspace on behalf of sessions."""

    def __init__(
        self,
        config: KVConfig | None = None,
        *,
        clock: Clock | None = None,
        rng: Any = None,
    ) -> None:
        self.config = config if config is not None else KVConfig()
        self.keyspace = Keyspace(
            self.config.databases, clock=clock, rng=rng, events=self
        )
        self.sessions: dict[int, Session] = {}
        self._next_id = 1
        self.started_ms = self.keyspace.clock.now_ms()
        self.stats = EngineStats()
        self.propagators: list[Propagator] = []
        self.pubsub = PubSubHub()
        self.blocking = BlockingManager(self)
        self.expirer = ActiveExpirer(self.keyspace)
        self.evictor = Evictor(self.keyspace, self._evicted)
        # True while EXEC runs queued commands: blocking commands must not block.
        self.in_exec = False
        # True while the AOF is replayed: memory limits do not apply.
        self.loading = False
        # (db, key) -> sessions WATCHing it.
        self.watchers: dict[tuple[int, bytes], set[Session]] = {}
        self._propagate_as: list[list[bytes]] | None = None
        self.persistence: Persistence = Persistence(self)
        # Installed by the server: begin a graceful shutdown (SHUTDOWN).
        self.shutdown_hook: Callable[[], None] | None = None

    # -- sessions ---------------------------------------------------------

    def open_session(self, **kwargs: Any) -> Session:
        """Create and register a session; see :class:`Session` for kwargs."""
        session = Session(self, self._next_id, **kwargs)
        self._next_id += 1
        if not self.config.requirepass:
            session.authenticated = True
        self.sessions[session.id] = session
        self.stats.connections_received += 1
        return session

    def close_session(self, session: Session) -> None:
        """Forget a session whose connection is gone."""
        session.closing = True
        self.pubsub.drop(session)
        self.unwatch_all(session)
        self.blocking.remove(session)
        self.sessions.pop(session.id, None)

    # -- execution --------------------------------------------------------

    def lookup(self, argv: list[bytes]) -> CommandSpec | None:
        return COMMANDS.get(argv[0].lower())

    def execute(self, session: Session, argv: list[bytes]) -> Any:
        """Run one command for ``session`` and return its reply."""
        session.last_active_ms = self.keyspace.clock.now_ms()
        spec = self.lookup(argv)
        if spec is None:
            return self._reject(session, _unknown_command(argv))
        session.last_command = spec.name
        if not spec.arity_ok(len(argv)):
            return self._reject(session, arity_error(spec.name))
        if not session.authenticated and "noauth" not in spec.flags:
            return self._reject(session, ReplyError("NOAUTH Authentication required."))
        if session.in_pubsub_mode and "pubsub" not in spec.flags:
            return self._reject(
                session,
                ReplyError(
                    f"ERR Can't execute '{spec.name}': only (P|S)SUBSCRIBE / "
                    "(P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this "
                    "context"
                ),
            )
        if spec.is_write and self.persistence.aof_error:
            return self._reject(
                session,
                ReplyError(
                    "MISCONF Errors writing to the AOF file: "
                    + self.persistence.aof_error
                ),
            )
        if (
            self.config.maxmemory
            and not self.loading
            # Evict before every command, as Redis does; refuse only those
            # that may grow the dataset.
            and not self.free_memory()
            and "denyoom" in spec.flags
        ):
            return self._reject(
                session,
                ReplyError("OOM command not allowed when used memory > 'maxmemory'."),
            )
        if session.multi is not None and "tx" not in spec.flags:
            if "nomulti" in spec.flags:
                return self._reject(
                    session, ReplyError("ERR Command not allowed inside a transaction")
                )
            session.multi.append(argv)
            return QUEUED
        reply = self.call(session, spec, argv)
        if self.blocking.has_ready:
            self.blocking.serve_ready()
        return reply

    def _reject(self, session: Session, error: ReplyError) -> ReplyError:
        self.stats.errors += 1
        if session.multi is not None:
            # A command that cannot even be queued dooms the transaction.
            session.multi_error = True
        return error

    def call(self, session: Session, spec: CommandSpec, argv: list[bytes]) -> Any:
        """Invoke a handler with time frozen, then settle and propagate."""
        ks = self.keyspace
        stats = self.stats.per_command.setdefault(spec.name, CommandStats())
        stats.calls += 1
        self.stats.commands_processed += 1
        dirty = ks.dirty
        db_index = session.db_index
        self._propagate_as = None
        ks.freeze_time()
        started = time.perf_counter_ns()
        try:
            reply = spec.handler(session, argv)
        except ReplyError as e:
            reply = e
        finally:
            ks.unfreeze_time()
            ks.settle()
        stats.usec += (time.perf_counter_ns() - started) // 1000
        if isinstance(reply, ReplyError):
            stats.failed += 1
            self.stats.errors += 1
        logged = self._take_override()
        if logged is None:
            logged = [argv] if ks.dirty != dirty else []
        if logged:
            self.propagate(db_index, logged)
        return reply

    def _take_override(self) -> list[list[bytes]] | None:
        override, self._propagate_as = self._propagate_as, None
        return override

    def propagate_as(self, *commands: list[bytes]) -> None:
        """Log the running command as ``commands`` instead of verbatim.

        Handlers call this when the original arguments would not replay
        to the same state: relative TTLs, random choices, blocking pops.
        With no arguments nothing is logged.
        """
        self._propagate_as = list(commands)

    def propagate(self, db_index: int, commands: list[list[bytes]]) -> None:
        for sink in self.propagators:
            sink(db_index, commands)

    def before_reply(self) -> None:
        """Called before replies are sent: make logged writes durable first."""
        self.persistence.flush_aof()

    # -- configuration ------------------------------------------------------

    def config_changed(self, attrs: list[str]) -> None:
        """React to CONFIG SET: apply settings that need more than a field."""
        if "maxmemory" in attrs or "maxmemory_policy" in attrs:
            self.free_memory()
        if "appendonly" in attrs:
            self.persistence.appendonly_changed()

    def reset_stats(self) -> None:
        self.stats = EngineStats()
        ks = self.keyspace
        ks.hits = ks.misses = ks.expired_keys = ks.evicted_keys = 0

    # -- memory -------------------------------------------------------------

    def free_memory(self) -> bool:
        """Evict per policy until under maxmemory; False if still over."""
        cfg = self.config
        if not self.evictor.over_limit(cfg.maxmemory):
            return True
        return self.evictor.evict(
            cfg.maxmemory, cfg.maxmemory_policy, cfg.maxmemory_samples
        )

    def _evicted(self, db: Database, key: bytes) -> None:
        self.propagate(db.index, [[b"DEL", key]])

    # -- transactions -------------------------------------------------------

    def run_transaction(self, session: Session, queued: list[list[bytes]]) -> list[Any]:
        """Execute queued commands back to back; errors become array entries.

        Writes are propagated wrapped in MULTI/EXEC so a replayed log
        applies the transaction atomically or not at all.
        """
        logged: list[tuple[int, list[list[bytes]]]] = []
        sinks, self.propagators = (
            self.propagators,
            [lambda db, cmds: logged.append((db, cmds))],
        )
        replies: list[Any] = []
        self.keyspace.freeze_time()
        self.in_exec = True
        try:
            for argv in queued:
                # Queueing already proved the command exists.
                spec = COMMANDS[argv[0].lower()]
                replies.append(self.call(session, spec, argv))
        finally:
            self.in_exec = False
            self.keyspace.unfreeze_time()
            self.propagators = sinks
        if logged:
            self.propagate(logged[0][0], [[b"MULTI"]])
            for db, cmds in logged:
                self.propagate(db, cmds)
            self.propagate(logged[-1][0], [[b"EXEC"]])
        return replies

    def end_transaction(self, session: Session) -> None:
        session.multi = None
        session.multi_error = False
        self.unwatch_all(session)

    def watch(self, session: Session, key: bytes) -> None:
        ident = (session.db_index, key)
        if ident in session.watched:
            return
        session.watched[ident] = session.db.exists(key)
        self.watchers.setdefault(ident, set()).add(session)

    def unwatch_all(self, session: Session) -> None:
        for ident in session.watched:
            sessions = self.watchers.get(ident)
            if sessions is not None:
                sessions.discard(session)
                if not sessions:
                    del self.watchers[ident]
        session.watched.clear()
        session.watch_dirty = False

    def watch_failed(self, session: Session) -> bool:
        """True if a watched key changed, or expired, since WATCH."""
        if session.watch_dirty:
            return True
        dbs = self.keyspace.dbs
        return any(
            existed and not dbs[db].exists(key)
            for (db, key), existed in session.watched.items()
        )

    def _touch_watchers(self, db: int, key: bytes) -> None:
        for session in self.watchers.get((db, key), ()):
            session.watch_dirty = True

    # -- housekeeping -------------------------------------------------------

    def cron(self) -> None:
        """Periodic housekeeping; the server calls this ``hz`` times a second."""
        self._close_idle_clients()
        # Backstop for the per-waiter timers the server arms.
        self.blocking.expire_due()
        # A quarter of the cron period, more with higher effort, like Redis.
        effort = self.config.active_expire_effort
        budget = (0.25 + 0.05 * (effort - 1)) / self.config.hz
        self.expirer.cycle(budget, effort)
        self.persistence.cron()
        for db in self.keyspace.dbs:
            # Finish table resizes that no write is driving forward.
            if db.data.is_rehashing:
                db.data.rehash_for(0.001)
            if db.expires.is_rehashing:
                db.expires.rehash_for(0.001)

    def check_output_limits(self, session: Session) -> None:
        """Disconnect ``session`` if its unsent output broke its class limit."""
        kind = "pubsub" if session.subscriptions else "normal"
        limit = self.config.output_limits.get(kind)
        if limit is None or session.closing:
            return
        size = session.output_size()
        if limit.hard and size > limit.hard:
            self._drop_slow_client(session, size, "hard")
            return
        if not limit.soft or size <= limit.soft:
            session.soft_limit_since = None
            return
        now = self.keyspace.clock.now_ms()
        if session.soft_limit_since is None:
            session.soft_limit_since = now
        elif now - session.soft_limit_since > limit.soft_seconds * 1000:
            self._drop_slow_client(session, size, "soft")

    def _drop_slow_client(self, session: Session, size: int, which: str) -> None:
        log.warning(
            "closing client id=%d addr=%s: output buffer %d bytes over the %s limit",
            session.id,
            session.addr,
            size,
            which,
        )
        self.stats.output_limit_disconnects += 1
        session.close(abort=True)

    def _close_idle_clients(self) -> None:
        timeout_ms = int(self.config.timeout * 1000)
        if timeout_ms <= 0:
            return
        now = self.keyspace.clock.now_ms()
        for session in list(self.sessions.values()):
            # Subscribers wait for messages and blocked clients have their
            # own timeout: neither is idle in the sense of this setting.
            if session.subscriptions or session.blocked:
                continue
            if now - session.last_active_ms > timeout_ms:
                session.close()

    # -- keyspace events ----------------------------------------------------

    def before_write(self, db: Database, key: bytes) -> None:
        if self.persistence.jobs:
            self.persistence.before_write(db.index, key)

    def modified(self, db: Database, key: bytes) -> None:
        if self.watchers:
            self._touch_watchers(db.index, key)
        self.blocking.signal(db.index, key)

    def flushed(self, db: Database) -> None:
        if self.persistence.jobs:
            self.persistence.flushed(db.index)
        self._touch_existing(db)

    def _touch_existing(self, db: Database) -> None:
        for index, key in list(self.watchers):
            if index == db.index and db.exists(key):
                self._touch_watchers(index, key)

    def swapped(self, a: Database, b: Database) -> None:
        # Watched keys that exist now changed too, and blocked clients may
        # find their key in the database that just arrived.
        for db in (a, b):
            self._touch_existing(db)
            for index, key in list(self.blocking.waiting):
                if index == db.index and db.exists(key):
                    self.blocking.signal(index, key)

    def expired(self, db: Database, key: bytes) -> None:
        self.propagate(db.index, [[b"DEL", key]])
