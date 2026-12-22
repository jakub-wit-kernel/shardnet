# SPDX-License-Identifier: Apache-2.0
"""``shardnet mq``: run the broker and talk to it from the shell.

Commands::

    shardnet mq serve [--host H] [--port P] [--data DIR] [--config FILE]
    shardnet mq topics create NAME [--partitions N] [--config KEY=VALUE ...]
    shardnet mq topics list
    shardnet mq topics delete NAME

Client commands find the broker through ``--bootstrap`` (default
``$SHARDNET_MQ_BOOTSTRAP`` or ``127.0.0.1:7092``). ``serve`` settings come
from, lowest precedence first: defaults, the TOML file, ``SHARDNET_MQ_*``
environment variables, and flags. Once listening it prints
``listening mq=<port>`` on stdout, then runs until SIGINT or SIGTERM and
drains in-flight requests before exiting.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from collections.abc import Callable, Coroutine, Sequence
from pathlib import Path
from typing import Any

from shardnet.common.config import build, env_overrides, load_toml, merge
from shardnet.common.errors import ConfigError, ShardnetError
from shardnet.common.lifecycle import run_service
from shardnet.common.log import configure_logging, get_logger

from .admin import Admin
from .broker import Broker
from .config import DEFAULT_PORT, BrokerConfig
from .errors import MQError

__all__ = ["main"]

log = get_logger("mq.cli")

ENV_PREFIX = "SHARDNET_MQ"
BOOTSTRAP_ENV = "SHARDNET_MQ_BOOTSTRAP"


def _default_bootstrap() -> str:
    return os.environ.get(BOOTSTRAP_ENV, f"127.0.0.1:{DEFAULT_PORT}")


def _key_value(text: str) -> tuple[str, str]:
    key, sep, value = text.partition("=")
    if not sep or not key:
        raise argparse.ArgumentTypeError(f"expected KEY=VALUE, got {text!r}")
    return key, value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="shardnet mq",
        description="Persistent message broker with topics and consumer groups.",
    )
    parser.add_argument(
        "--log-level", default=None, help="error, warn, info or debug (default: info)"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    serve = sub.add_parser("serve", help="run the broker")
    serve.add_argument("--host", help="listen address (default 127.0.0.1)")
    serve.add_argument("--port", type=int, help=f"listen port (default {DEFAULT_PORT})")
    serve.add_argument("--data", type=Path, help="data directory (default ./mq-data)")
    serve.add_argument("--config", type=Path, help="TOML file with broker settings")
    serve.add_argument(
        "--drain", type=float, default=5.0, help="seconds to drain on shutdown"
    )
    serve.set_defaults(func=_cmd_serve)

    topics = sub.add_parser("topics", help="create, list or delete topics")
    topic_cmds = topics.add_subparsers(dest="topics_command", required=True)
    create = topic_cmds.add_parser("create", help="create a topic")
    create.add_argument("name")
    create.add_argument("--partitions", type=int, default=1)
    create.add_argument(
        "--config",
        type=_key_value,
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="topic setting override, e.g. retention_bytes=1GiB (repeatable)",
    )
    create.set_defaults(func=_cmd_topics_create)
    listing = topic_cmds.add_parser("list", help="list topics with partition stats")
    listing.set_defaults(func=_cmd_topics_list)
    delete = topic_cmds.add_parser("delete", help="delete a topic and its data")
    delete.add_argument("name")
    delete.set_defaults(func=_cmd_topics_delete)

    for p in (create, listing, delete):
        _add_bootstrap(p)
    return parser


def _add_bootstrap(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--bootstrap",
        default=None,
        help=f"broker address (default ${BOOTSTRAP_ENV} or 127.0.0.1:{DEFAULT_PORT})",
    )


def _bootstrap(args: argparse.Namespace) -> str:
    return str(args.bootstrap or _default_bootstrap())


# -- serve -------------------------------------------------------------------


def load_broker_config(args: argparse.Namespace) -> BrokerConfig:
    """Defaults < TOML file < environment < command-line flags."""
    data: dict[str, Any] = load_toml(args.config) if args.config else {}
    data = merge(data, env_overrides(ENV_PREFIX))
    data.pop("bootstrap", None)  # a client setting that may share the prefix
    flags = {
        key: value
        for key, value in (
            ("host", args.host),
            ("port", args.port),
            ("data_dir", args.data),
        )
        if value is not None
    }
    return build(BrokerConfig, merge(data, flags))


def _cmd_serve(args: argparse.Namespace) -> int:
    try:
        config = load_broker_config(args)
    except ConfigError as e:
        print(f"shardnet mq: {e}", file=sys.stderr)
        return 2
    broker = Broker(config)

    def ready() -> None:
        print(f"listening mq={broker.port}", flush=True)

    try:
        asyncio.run(run_service(broker, drain=args.drain, on_ready=ready))
    except (ShardnetError, OSError) as e:
        print(f"shardnet mq: {e}", file=sys.stderr)
        return 1
    return 0


# -- topics ------------------------------------------------------------------


async def _topics_create(args: argparse.Namespace) -> int:
    async with Admin(_bootstrap(args)) as admin:
        await admin.create_topic(args.name, args.partitions, dict(args.config))
    print(f"created topic {args.name} with {args.partitions} partition(s)")
    return 0


async def _topics_list(args: argparse.Namespace) -> int:
    async with Admin(_bootstrap(args)) as admin:
        topics = await admin.list_topics()
    print(f"{'TOPIC':<24} {'PART':>4} {'START':>10} {'END':>10} {'SIZE':>12} SEGMENTS")
    for topic in topics:
        for p in topic.partitions:
            print(
                f"{topic.name:<24} {p.partition:>4} {p.log_start_offset:>10} "
                f"{p.high_watermark:>10} {p.size_bytes:>12} {p.segments}"
            )
    return 0


async def _topics_delete(args: argparse.Namespace) -> int:
    async with Admin(_bootstrap(args)) as admin:
        await admin.delete_topic(args.name)
    print(f"deleted topic {args.name}")
    return 0


def _client_command(
    run: Callable[[argparse.Namespace], Coroutine[Any, Any, int]],
) -> Callable[[argparse.Namespace], int]:
    """Run an async client command, reporting broker errors tidily."""

    def wrapper(args: argparse.Namespace) -> int:
        try:
            return asyncio.run(run(args))
        except MQError as e:
            print(f"shardnet mq: {e}", file=sys.stderr)
            return 1

    return wrapper


_cmd_topics_create = _client_command(_topics_create)
_cmd_topics_list = _client_command(_topics_list)
_cmd_topics_delete = _client_command(_topics_delete)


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
