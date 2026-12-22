# SPDX-License-Identifier: Apache-2.0
"""INFO: server state as ``# Section`` blocks of ``field:value`` lines.

Field names follow Redis where the concept exists, so dashboards and
client libraries that parse INFO keep working. ``INFO`` without
arguments returns the default sections; ``all`` adds commandstats.
Each section is a plain function of the engine, listed in
:data:`SECTIONS` in the order INFO prints them.
"""

from __future__ import annotations

import os
import secrets
from collections.abc import Callable
from typing import TYPE_CHECKING, Final

from shardnet import __version__
from shardnet.common.units import format_size

if TYPE_CHECKING:
    from .engine import Engine

__all__ = ["COMPAT_VERSION", "RUN_ID", "SECTIONS", "build_info"]

Fields = list[tuple[str, object]]

# The Redis version whose behaviour this server follows, as HELLO and
# INFO report it to clients that enable features by version.
COMPAT_VERSION: Final = "7.2.0"
RUN_ID: Final = secrets.token_hex(20)


def _human(n: int) -> str:
    return format_size(n).replace("i", "")


def _server(e: Engine) -> Fields:
    uptime = (e.keyspace.clock.now_ms() - e.started_ms) // 1000
    return [
        ("redis_version", COMPAT_VERSION),
        ("shardnet_version", __version__),
        ("redis_mode", "standalone"),
        ("process_id", os.getpid()),
        ("run_id", RUN_ID),
        ("tcp_port", e.config.port),
        ("uptime_in_seconds", uptime),
        ("uptime_in_days", uptime // 86400),
        ("hz", e.config.hz),
    ]


def _clients(e: Engine) -> Fields:
    return [
        ("connected_clients", len(e.sessions)),
        ("maxclients", e.config.maxclients),
        ("blocked_clients", len(e.blocking)),
        ("pubsub_clients", sum(1 for s in e.sessions.values() if s.subscriptions)),
        ("watching_clients", sum(1 for s in e.sessions.values() if s.watched)),
    ]


def _memory(e: Engine) -> Fields:
    used = e.keyspace.used_memory
    return [
        ("used_memory", used),
        ("used_memory_human", _human(used)),
        ("maxmemory", e.config.maxmemory),
        ("maxmemory_human", _human(e.config.maxmemory)),
        ("maxmemory_policy", e.config.maxmemory_policy),
    ]


def _persistence(e: Engine) -> Fields:
    return e.persistence.info()


def _stats(e: Engine) -> Fields:
    ks, st = e.keyspace, e.stats
    return [
        ("total_connections_received", st.connections_received),
        ("total_commands_processed", st.commands_processed),
        ("rejected_connections", st.connections_rejected),
        ("expired_keys", ks.expired_keys),
        ("expired_stale_perc", f"{e.expirer.stale_ratio * 100:.2f}"),
        ("expired_time_cap_reached_count", e.expirer.time_limit_hits),
        ("evicted_keys", ks.evicted_keys),
        ("keyspace_hits", ks.hits),
        ("keyspace_misses", ks.misses),
        ("pubsub_channels", len(e.pubsub.channels)),
        ("pubsub_patterns", e.pubsub.numpat()),
        ("total_error_replies", st.errors),
        ("client_output_buffer_limit_disconnections", st.output_limit_disconnects),
        ("client_query_buffer_limit_disconnections", st.query_limit_disconnects),
    ]


def _replication(e: Engine) -> Fields:
    return [("role", "master"), ("connected_slaves", 0)]


def _cpu(e: Engine) -> Fields:
    times = os.times()
    return [
        ("used_cpu_sys", f"{times.system:.6f}"),
        ("used_cpu_user", f"{times.user:.6f}"),
    ]


def _commandstats(e: Engine) -> Fields:
    out: Fields = []
    for name, cs in sorted(e.stats.per_command.items()):
        per_call = cs.usec / cs.calls if cs.calls else 0.0
        out.append(
            (
                f"cmdstat_{name}",
                f"calls={cs.calls},usec={cs.usec},usec_per_call={per_call:.2f},"
                f"rejected_calls=0,failed_calls={cs.failed}",
            )
        )
    return out


def _keyspace(e: Engine) -> Fields:
    now = e.keyspace.now()
    out: Fields = []
    for db in e.keyspace.dbs:
        if not len(db):
            continue
        ttls = [when - now for when in db.expires.values() if when > now]
        avg_ttl = sum(ttls) // len(ttls) if ttls else 0
        out.append(
            (
                f"db{db.index}",
                f"keys={len(db)},expires={len(db.expires)},avg_ttl={avg_ttl}",
            )
        )
    return out


SECTIONS: dict[str, Callable[[Engine], Fields]] = {
    "server": _server,
    "clients": _clients,
    "memory": _memory,
    "persistence": _persistence,
    "stats": _stats,
    "replication": _replication,
    "cpu": _cpu,
    "commandstats": _commandstats,
    "keyspace": _keyspace,
}
_NOT_DEFAULT: Final = frozenset({"commandstats"})


def build_info(engine: Engine, requested: list[str]) -> str:
    """The INFO text for ``requested`` sections (empty means default)."""
    wanted = [r.lower() for r in requested] or ["default"]
    names: list[str] = []
    for name in wanted:
        if name in ("all", "everything"):
            names += list(SECTIONS)
        elif name == "default":
            names += [n for n in SECTIONS if n not in _NOT_DEFAULT]
        elif name in SECTIONS:
            names.append(name)
    blocks = []
    for name in dict.fromkeys(names):
        lines = [f"# {name.capitalize()}"]
        lines += [f"{key}:{value}" for key, value in SECTIONS[name](engine)]
        blocks.append("\r\n".join(lines) + "\r\n")
    return "\r\n".join(blocks)
