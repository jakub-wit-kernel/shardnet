# SPDX-License-Identifier: Apache-2.0
"""``shardnet`` command-line entry point.

Each service package provides ``shardnet.<package>.cli.main(argv) -> int``
and is registered in :data:`COMMANDS`. Packages are imported only when
their command runs, so ``shardnet --help`` stays fast and one broken
package cannot take down the others.
"""

from __future__ import annotations

import importlib
import sys
from collections.abc import Callable, Sequence
from typing import NamedTuple

from . import __version__

__all__ = ["COMMANDS", "Command", "main"]


class Command(NamedTuple):
    module: str
    summary: str


COMMANDS: dict[str, Command] = {
    "echo": Command(
        "shardnet.runtime.cli", "sharded TCP/UDP echo server on the asyncio runtime"
    ),
    "http": Command("shardnet.http.cli", "HTTP/1.1 and WebSocket server"),
    "kv": Command("shardnet.kv.cli", "Redis-protocol (RESP) in-memory key-value store"),
    "mq": Command("shardnet.mq.cli", "persistent message broker with consumer groups"),
    "dns": Command(
        "shardnet.dns.cli", "authoritative and caching DNS server and client"
    ),
    "bench": Command("shardnet.bench.cli", "load generator and benchmark reports"),
    "gateway": Command("shardnet.gateway.cli", "HTTP reverse proxy and API gateway"),
}


def _usage() -> str:
    width = max(len(name) for name in COMMANDS)
    lines = [
        "usage: shardnet <command> [options]",
        "       shardnet <command> --help",
        "",
        "commands:",
    ]
    lines += [f"  {name:<{width}}  {cmd.summary}" for name, cmd in COMMANDS.items()]
    lines += [
        "",
        "options:",
        "  -h, --help     show this help",
        "  --version      show the version",
    ]
    return "\n".join(lines)


def _load(command: Command) -> Callable[[Sequence[str]], int]:
    module = importlib.import_module(command.module)
    entry = getattr(module, "main", None)
    if not callable(entry):
        raise ImportError(f"{command.module} has no main()")
    return entry  # type: ignore[no-any-return]


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if not args or args[0] in ("-h", "--help", "help"):
        print(_usage())
        return 0 if args else 2
    if args[0] == "--version":
        print(f"shardnet {__version__}")
        return 0
    name, rest = args[0], args[1:]
    command = COMMANDS.get(name)
    if command is None:
        print(f"shardnet: unknown command {name!r}\n", file=sys.stderr)
        print(_usage(), file=sys.stderr)
        return 2
    try:
        entry = _load(command)
    except ImportError as e:
        print(f"shardnet: command {name!r} is unavailable: {e}", file=sys.stderr)
        return 1
    try:
        return entry(rest)
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
