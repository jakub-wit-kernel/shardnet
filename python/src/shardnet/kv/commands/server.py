# SPDX-License-Identifier: Apache-2.0
"""Server commands: INFO, CONFIG, COMMAND, TIME and SHUTDOWN."""

from __future__ import annotations

from typing import Any

from ..config import ConfigSetError, apply_params, format_param, param_names
from ..errors import SYNTAX
from ..glob import compile_glob
from ..info import build_info
from ..registry import COMMANDS, NO_REPLY, CommandSpec, command
from ..resp import OK, ReplyError, RespSet, SimpleString, VerbatimString
from ..session import Session

# Our flag names as COMMAND INFO spells them.
_FLAG_NAMES = {"noauth": "no_auth", "nomulti": "no_multi"}


def _unknown_subcommand(argv: list[bytes]) -> ReplyError:
    return ReplyError(
        f"ERR unknown subcommand '{argv[1].decode('utf-8', 'replace')}'. "
        f"Try {argv[0].decode().upper()} HELP."
    )


@command("info", -1, "fast")
def info(s: Session, argv: list[bytes]) -> Any:
    text = build_info(s.engine, [a.decode("utf-8", "replace") for a in argv[1:]])
    data = text.encode()
    return VerbatimString("txt", data) if s.protocol >= 3 else data


@command("config", -2, "admin")
def config(s: Session, argv: list[bytes]) -> Any:
    sub = argv[1].upper()
    cfg = s.engine.config
    if sub == b"GET" and len(argv) >= 3:
        names = param_names()
        matchers = [compile_glob(p.lower()) for p in argv[2:]]
        return {
            name.encode(): format_param(cfg, attr).encode()
            for name, attr in names.items()
            if any(m(name.encode()) for m in matchers)
        }
    if sub == b"SET" and len(argv) >= 4 and len(argv) % 2 == 0:
        pairs = [
            (argv[i].decode("utf-8", "replace"), argv[i + 1].decode("utf-8", "replace"))
            for i in range(2, len(argv), 2)
        ]
        try:
            changed = apply_params(cfg, pairs)
        except ConfigSetError as e:
            if e.reason == "unknown option":
                raise ReplyError(
                    f"ERR Unknown option or number of arguments for CONFIG SET - "
                    f"'{e.name}'"
                ) from None
            raise ReplyError(
                f"ERR CONFIG SET failed (possibly related to argument '{e.name}') - "
                f"{e.reason}"
            ) from None
        s.engine.config_changed(changed)
        return OK
    if sub == b"RESETSTAT" and len(argv) == 2:
        s.engine.reset_stats()
        return OK
    if sub in (b"GET", b"SET", b"RESETSTAT"):
        raise ReplyError(
            f"ERR wrong number of arguments for 'config|{sub.lower().decode()}' command"
        )
    raise _unknown_subcommand(argv)


def command_info(spec: CommandSpec) -> list[Any]:
    """One COMMAND INFO entry in Redis 7's ten-element layout."""
    flags = RespSet(
        SimpleString(_FLAG_NAMES.get(f, f).encode())
        for f in sorted(spec.flags)
        if f != "tx"
    )
    return [
        spec.name.encode(),
        spec.arity,
        flags,
        spec.first_key,
        spec.last_key,
        spec.key_step,
        [],
        [],
        [],
        [],
    ]


@command("command", -1, "")
def command_(s: Session, argv: list[bytes]) -> Any:
    if len(argv) == 1:
        return [command_info(spec) for spec in COMMANDS.values()]
    sub = argv[1].upper()
    if sub == b"COUNT" and len(argv) == 2:
        return len(COMMANDS)
    if sub == b"INFO":
        names = argv[2:] or list(COMMANDS)
        return [
            command_info(COMMANDS[n.lower()]) if n.lower() in COMMANDS else None
            for n in names
        ]
    if sub == b"LIST" and len(argv) == 2:
        return [spec.name.encode() for spec in COMMANDS.values()]
    if sub == b"DOCS":
        # No documentation is shipped; redis-cli copes with an empty map.
        return {}
    raise _unknown_subcommand(argv)


@command("time", 1, "fast")
def time_(s: Session, argv: list[bytes]) -> Any:
    ms = s.engine.keyspace.clock.now_ms()
    return [b"%d" % (ms // 1000), b"%d" % (ms % 1000 * 1000)]


@command("shutdown", -1, "admin nomulti")
def shutdown(s: Session, argv: list[bytes]) -> Any:
    options = {a.upper() for a in argv[1:]}
    if (
        not options <= {b"SAVE", b"NOSAVE", b"NOW", b"FORCE"}
        or {
            b"SAVE",
            b"NOSAVE",
        }
        <= options
    ):
        raise ReplyError(SYNTAX)
    engine = s.engine
    if engine.shutdown_hook is None:
        raise ReplyError("ERR SHUTDOWN is not available in this process")
    persistence = engine.persistence
    save = b"SAVE" in options or (
        bool(engine.config.save_points) and b"NOSAVE" not in options
    )
    if save:
        try:
            persistence.save()
        except ReplyError:
            if b"FORCE" not in options:
                raise ReplyError("ERR Errors trying to SHUTDOWN. Check logs.") from None
    # Saved now (or deliberately not): nothing left to save on the way out.
    persistence.final_save = False
    engine.shutdown_hook()
    s.close_after_reply = True
    return NO_REPLY
