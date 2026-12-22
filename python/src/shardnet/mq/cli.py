# SPDX-License-Identifier: Apache-2.0
"""``shardnet mq``: run the broker and talk to it from the shell.

Commands::

    shardnet mq serve [--host H] [--port P] [--data DIR] [--config FILE]
    shardnet mq topics create NAME [--partitions N] [--config KEY=VALUE ...]
    shardnet mq topics list
    shardnet mq topics delete NAME
    shardnet mq produce TOPIC [--parse-key] [--separator SEP] [--acks A]
                              [--header KEY=VALUE ...]
    shardnet mq consume TOPIC [--group G] [--from-beginning] [--max N]
                              [--print-key] [--print-headers]
    shardnet mq groups list
    shardnet mq groups describe GROUP
    shardnet mq groups delete GROUP

Client commands find the broker through ``--bootstrap`` (default
``$SHARDNET_MQ_BOOTSTRAP`` or ``127.0.0.1:7092``). ``serve`` settings come
from, lowest precedence first: defaults, the TOML file, ``SHARDNET_MQ_*``
environment variables, and flags. Once listening it prints
``listening mq=<port>`` on stdout, then runs until SIGINT or SIGTERM and
drains in-flight requests before exiting.

``produce`` sends one record per stdin line (with ``--parse-key``, the
text before the first separator is the key, and ``--header`` adds the
same header to every record). ``consume`` prints one
record per line until ``--max`` records, ``--timeout`` seconds without
a record, or a signal; with ``--group`` it consumes as a group member
and commits its position on exit. ``groups describe`` shows, per
partition, the committed offset, the end of the log, the lag between
them and the member that owns the partition.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import os
import sys
from collections.abc import Callable, Coroutine, Iterable, Sequence
from pathlib import Path
from typing import Any

from shardnet.common.config import build, env_overrides, load_toml, merge
from shardnet.common.errors import ConfigError, ShardnetError
from shardnet.common.lifecycle import ShutdownSignal, run_service
from shardnet.common.log import configure_logging, get_logger

from . import messages as m
from .admin import Admin
from .assignors import decode_assignment
from .broker import Broker
from .config import DEFAULT_PORT, BrokerConfig
from .consumer import Consumer, OffsetReset
from .errors import MQError
from .producer import Producer, RecordMetadata
from .records import Header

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

    produce = sub.add_parser("produce", help="send stdin lines as records")
    produce.add_argument("topic")
    produce.add_argument(
        "--parse-key", action="store_true", help="split each line into KEY<sep>VALUE"
    )
    produce.add_argument("--separator", default="=", help="key separator (default =)")
    produce.add_argument(
        "--partition", type=int, help="send everything to this partition"
    )
    produce.add_argument(
        "--acks", choices=["0", "1", "all"], default="1", help="acknowledgement level"
    )
    produce.add_argument(
        "--header",
        type=_key_value,
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="header added to every record (repeatable)",
    )
    produce.add_argument("--linger-ms", type=int, default=5)
    produce.set_defaults(func=_cmd_produce)

    consume = sub.add_parser("consume", help="print records, one per line")
    consume.add_argument("topic")
    consume.add_argument("--group", help="consume as a member of this group")
    consume.add_argument(
        "--from-beginning",
        action="store_true",
        help="start at the oldest record when there is no committed offset",
    )
    consume.add_argument("--max", type=int, help="exit after this many records")
    consume.add_argument(
        "--timeout", type=float, help="exit after this many seconds without a record"
    )
    consume.add_argument("--print-key", action="store_true", help="print KEY<sep>VALUE")
    consume.add_argument(
        "--print-headers",
        action="store_true",
        help="prefix each line with its headers as K=V,K=V and a tab",
    )
    consume.add_argument("--separator", default="=", help="key separator (default =)")
    consume.set_defaults(func=_cmd_consume)

    groups = sub.add_parser("groups", help="inspect consumer groups")
    group_cmds = groups.add_subparsers(dest="groups_command", required=True)
    group_list = group_cmds.add_parser("list", help="list groups and their state")
    group_list.set_defaults(func=_cmd_groups_list)
    describe = group_cmds.add_parser(
        "describe", help="members, assignments, committed offsets and lag"
    )
    describe.add_argument("group")
    describe.set_defaults(func=_cmd_groups_describe)
    group_delete = group_cmds.add_parser(
        "delete", help="delete an inactive group and its committed offsets"
    )
    group_delete.add_argument("group")
    group_delete.set_defaults(func=_cmd_groups_delete)

    for p in (
        create,
        listing,
        delete,
        produce,
        consume,
        group_list,
        describe,
        group_delete,
    ):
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


# -- produce / consume -------------------------------------------------------


class _Tally:
    """Counts acknowledged and failed sends without keeping the futures."""

    def __init__(self) -> None:
        self.sent = 0
        self.failed = 0
        self.first_error: BaseException | None = None

    def __call__(self, future: asyncio.Future[RecordMetadata]) -> None:
        error = None if future.cancelled() else future.exception()
        if future.cancelled() or error is not None:
            self.failed += 1
            self.first_error = self.first_error or error
        else:
            self.sent += 1


async def _produce(args: argparse.Namespace) -> int:
    loop = asyncio.get_running_loop()
    stdin = sys.stdin.buffer
    separator = args.separator.encode()
    acks = m.ACKS_ALL if args.acks == "all" else int(args.acks)
    headers = tuple((k, v.encode()) for k, v in args.header)
    tally = _Tally()
    async with Producer(
        _bootstrap(args), acks=acks, linger_ms=args.linger_ms
    ) as producer:
        await producer.partition_count(args.topic)  # fail fast on a missing topic
        while True:
            # One line per hop keeps interactive input flowing record by record.
            raw = await loop.run_in_executor(None, stdin.readline)
            if not raw:
                break
            value = raw.rstrip(b"\r\n")
            key = None
            if args.parse_key:
                head, sep, tail = value.partition(separator)
                if sep:
                    key, value = head, tail
            future = await producer.send(
                args.topic, value, key=key, headers=headers, partition=args.partition
            )
            future.add_done_callback(tally)
        await producer.flush()
    print(f"produced {tally.sent} record(s)", file=sys.stderr)
    if tally.failed:
        print(
            f"shardnet mq: {tally.failed} record(s) failed: {tally.first_error}",
            file=sys.stderr,
        )
        return 1
    return 0


async def _consume(args: argparse.Namespace) -> int:
    reset: OffsetReset = "earliest" if args.from_beginning else "latest"
    consumer = Consumer(_bootstrap(args), group_id=args.group, auto_offset_reset=reset)
    out = sys.stdout.buffer
    separator = args.separator.encode()
    remaining = args.max
    loop = asyncio.get_running_loop()
    last_record = loop.time()
    async with ShutdownSignal() as stop, consumer:
        if args.group:
            consumer.subscribe([args.topic])
        else:
            admin = Admin(_bootstrap(args))
            try:
                count = await admin.partition_count(args.topic)
            finally:
                await admin.close()
            consumer.assign((args.topic, p) for p in range(count))
        while not stop.is_set() and (remaining is None or remaining > 0):
            limit = 500 if remaining is None else min(500, remaining)
            records = await consumer.poll(timeout_ms=200, max_records=limit)
            for record in records:
                if args.print_headers:
                    out.write(_format_headers(record.headers) + b"\t")
                if args.print_key:
                    out.write((record.key or b"") + separator)
                out.write((record.value or b"") + b"\n")
            out.flush()
            if records:
                last_record = loop.time()
                if remaining is not None:
                    remaining -= len(records)
            elif args.timeout is not None and loop.time() - last_record >= args.timeout:
                break
    return 0


def _format_headers(headers: Iterable[Header]) -> bytes:
    """``K=V,K=V``; a header without a value prints as its bare key."""
    return b",".join(
        k.encode() if v is None else k.encode() + b"=" + v for k, v in headers
    )


# -- groups ------------------------------------------------------------------


async def _groups_list(args: argparse.Namespace) -> int:
    async with Admin(_bootstrap(args)) as admin:
        groups = await admin.list_groups()
    print(f"{'GROUP':<32} STATE")
    for group_id, state in groups:
        print(f"{group_id:<32} {state}")
    return 0


async def _groups_describe(args: argparse.Namespace) -> int:
    async with Admin(_bootstrap(args)) as admin:
        info = await admin.describe_group(args.group)
        committed = await admin.committed_offsets(args.group)
        owners: dict[tuple[str, int], str] = {}
        for member in info.members:
            for topic, partitions in decode_assignment(member.assignment).items():
                for partition in partitions:
                    owners[topic, partition] = member.member_id
        topics = sorted({t for t, _ in committed} | {t for t, _ in owners})
        ends: dict[tuple[str, int], int] = {}
        for topic in topics:
            with contextlib.suppress(MQError):  # deleted since the commit
                for partition, end in (await admin.list_offsets(topic)).items():
                    ends[topic, partition] = end
    print(
        f"group {info.group_id}: {info.state}, generation {info.generation}, "
        f"protocol {info.protocol or '-'}, {len(info.members)} member(s)"
    )
    print(f"{'TOPIC':<24} {'PART':>4} {'COMMITTED':>10} {'END':>10} {'LAG':>8} MEMBER")
    for tp in sorted(set(ends) | set(committed)):
        offset = committed.get(tp, -1)
        end = ends.get(tp, -1)
        lag = end - offset if offset >= 0 and end >= 0 else "-"
        shown = offset if offset >= 0 else "-"
        print(
            f"{tp[0]:<24} {tp[1]:>4} {shown:>10} {end:>10} {lag:>8} "
            f"{owners.get(tp, '-')}"
        )
    return 0


async def _groups_delete(args: argparse.Namespace) -> int:
    async with Admin(_bootstrap(args)) as admin:
        await admin.delete_group(args.group)
    print(f"deleted group {args.group}")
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
_cmd_produce = _client_command(_produce)
_cmd_consume = _client_command(_consume)
_cmd_groups_list = _client_command(_groups_list)
_cmd_groups_describe = _client_command(_groups_describe)
_cmd_groups_delete = _client_command(_groups_delete)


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
