# SPDX-License-Identifier: Apache-2.0
"""``shardnet kv``: run the key-value server and talk to it from the shell.

Commands::

    shardnet kv serve [--host H] [--port P] [--config FILE] [--dir DIR]
                      [--appendonly] [--maxmemory SIZE]
                      [--maxmemory-policy POLICY] [--requirepass PASS]

``serve`` settings come from, lowest precedence first: defaults, the
TOML file (keys are the setting names, e.g. ``maxmemory_policy``),
``SHARDNET_KV_*`` environment variables and flags. Once listening it
prints ``listening kv=<port>`` on stdout, then runs until SIGINT or
SIGTERM, lets clients finish, and syncs the AOF (and saves a snapshot
if save points are set) before exiting.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Callable, Sequence
from typing import Any

from shardnet.common.config import build, env_overrides, load_toml, merge
from shardnet.common.errors import ConfigError, ShardnetError
from shardnet.common.lifecycle import run_service
from shardnet.common.log import configure_logging

from .config import KVConfig
from .evict import POLICIES
from .server import KVServer

__all__ = ["build_parser", "load_config", "main"]

ENV_PREFIX = "SHARDNET_KV"


# -- serve --------------------------------------------------------------------


def load_config(args: argparse.Namespace) -> KVConfig:
    """Defaults < TOML file < environment < command-line flags."""
    data: dict[str, Any] = load_toml(args.config) if args.config else {}
    data = merge(data, env_overrides(ENV_PREFIX))
    flags = {
        key: value
        for key, value in (
            ("host", args.host),
            ("port", args.port),
            ("dir", args.dir),
            ("appendonly", args.appendonly),
            ("maxmemory", args.maxmemory),
            ("maxmemory_policy", args.maxmemory_policy),
            ("requirepass", args.requirepass),
        )
        if value is not None
    }
    return build(KVConfig, merge(data, flags))


def _cmd_serve(args: argparse.Namespace) -> int:
    try:
        config = load_config(args)
    except ConfigError as e:
        print(f"shardnet kv: {e}", file=sys.stderr)
        return 2
    server = KVServer(config)

    def ready() -> None:
        print(f"listening kv={server.port}", flush=True)

    try:
        asyncio.run(run_service(server, drain=args.drain, on_ready=ready))
    except (ShardnetError, OSError) as e:
        print(f"shardnet kv: {e}", file=sys.stderr)
        return 1
    return 0


# -- arguments ----------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="shardnet kv",
        description="Redis-protocol in-memory key-value store.",
    )
    parser.add_argument(
        "--log-level", default=None, help="debug, info, warning or error"
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    serve = sub.add_parser("serve", help="run the server")
    serve.add_argument("--host", help="address to listen on (default 127.0.0.1)")
    serve.add_argument("--port", type=int, help="port, 0 for any (default 6379)")
    serve.add_argument("--config", help="TOML file with settings")
    serve.add_argument("--dir", help="directory for the snapshot and the AOF")
    serve.add_argument(
        "--appendonly",
        action="store_true",
        default=None,
        help="log every write to the append-only file",
    )
    serve.add_argument("--maxmemory", help="memory limit, e.g. 256MiB (0: none)")
    serve.add_argument("--maxmemory-policy", choices=POLICIES)
    serve.add_argument("--requirepass", help="password clients must AUTH with")
    serve.add_argument(
        "--drain", type=float, default=5.0, help="seconds to drain on shutdown"
    )
    serve.set_defaults(func=_cmd_serve)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        configure_logging(args.log_level)
    except ValueError as e:
        parser.error(str(e))
    func: Callable[[argparse.Namespace], int] = args.func
    return func(args)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
