# SPDX-License-Identifier: Apache-2.0
"""``shardnet bench``: run a load test, a scenario matrix, or compare runs.

``run`` takes ``snbench``'s options (``--conns``, ``--depth``, ``--size``,
``--duration``, ``--warmup``) plus the protocol, the load model and the
output format. Like ``snbench`` it exits 1 when no request completed or
any error occurred, so scripts can rely on the status alone.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TypeVar

from shardnet.common.errors import ConfigError
from shardnet.common.log import configure_logging
from shardnet.common.units import parse_duration, parse_size

from .multiproc import WorkerError, run_processes
from .render import FORMATS, render, render_text
from .result import RunResult
from .workload import HTTP_METHODS, PROTOCOLS, Workload

__all__ = ["main"]

T = TypeVar("T")

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_USAGE = 2


def _arg_type(parse: Callable[[str], T], what: str) -> Callable[[str], T]:
    def convert(text: str) -> T:
        try:
            return parse(text)
        except ValueError as e:
            raise argparse.ArgumentTypeError(f"invalid {what}: {e}") from None

    convert.__name__ = what
    return convert


_size = _arg_type(parse_size, "size")
_duration = _arg_type(parse_duration, "duration")


def _add_run_options(p: argparse.ArgumentParser) -> None:
    d = Workload()
    target = p.add_argument_group("target")
    target.add_argument("--proto", choices=PROTOCOLS, default=d.proto)
    target.add_argument("--host", default=d.host)
    target.add_argument("--port", type=int, default=d.port)

    load = p.add_argument_group("load")
    load.add_argument("--conns", type=int, default=d.conns, help="connections")
    load.add_argument(
        "--depth", type=int, default=d.depth, help="requests in flight per connection"
    )
    load.add_argument(
        "--size", type=_size, default=d.size, help="message, value or body size"
    )
    load.add_argument("--duration", type=_duration, default=d.duration)
    load.add_argument("--warmup", type=_duration, default=d.warmup)
    load.add_argument(
        "--rate",
        type=float,
        default=d.rate,
        help="open loop: total requests per second (0: closed loop)",
    )
    load.add_argument("--processes", type=int, default=d.processes)
    load.add_argument(
        "--ramp", type=_duration, default=d.ramp, help="spread connects over this time"
    )
    load.add_argument("--timeout", type=_duration, default=d.timeout)
    load.add_argument("--connect-timeout", type=_duration, default=d.connect_timeout)
    load.add_argument(
        "--udp-loss",
        type=_duration,
        default=d.udp_loss,
        help="UDP: count a request lost after this long",
    )
    load.add_argument("--seed", type=int, default=d.seed)

    proto = p.add_argument_group("protocol")
    proto.add_argument("--method", choices=HTTP_METHODS, type=str.upper, default="GET")
    proto.add_argument("--path", default=d.path)
    proto.add_argument(
        "--header",
        action="append",
        default=[],
        metavar="'NAME: VALUE'",
        help="extra HTTP header (repeatable)",
    )
    proto.add_argument(
        "--resp-ops", default=d.resp_ops, help="RESP mix, e.g. get=9,set=1"
    )
    proto.add_argument("--keyspace", type=int, default=d.keyspace)
    proto.add_argument("--line", default=d.line, help="line protocol request")

    out = p.add_argument_group("output")
    out.add_argument("--format", choices=FORMATS, default="text")
    out.add_argument("--output", type=Path, help="write the report here")
    out.add_argument("--name", default="", help="label for this run")
    out.add_argument(
        "--chart", action="store_true", help="add latency and throughput charts"
    )
    out.add_argument("--ascii", action="store_true", help="ASCII-only charts")


def _workload_from_args(args: argparse.Namespace) -> Workload:
    return Workload(
        proto=args.proto,
        host=args.host,
        port=args.port,
        conns=args.conns,
        depth=args.depth,
        size=args.size,
        duration=args.duration,
        warmup=args.warmup,
        rate=args.rate,
        processes=args.processes,
        ramp=args.ramp,
        timeout=args.timeout,
        connect_timeout=args.connect_timeout,
        udp_loss=args.udp_loss,
        method=args.method,
        path=args.path,
        headers=tuple(args.header),
        resp_ops=args.resp_ops,
        keyspace=args.keyspace,
        line=args.line,
        seed=args.seed,
    )


def _write(path: Path | None, text: str) -> None:
    if path is None:
        sys.stdout.write(text if text.endswith("\n") else text + "\n")
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text if text.endswith("\n") else text + "\n", encoding="utf-8")


def cmd_run(args: argparse.Namespace) -> int:
    workload = _workload_from_args(args)
    stats = run_processes(workload)
    result = RunResult(workload, stats, name=args.name)
    if args.output is not None:
        # The file gets the requested format; the terminal still gets
        # the snbench-style summary and RESULT line.
        _write(args.output, render([result], args.format, chart=args.chart))
        _write(None, render_text(result, chart=args.chart, ascii_only=args.ascii))
    else:
        _write(
            None,
            render([result], args.format, chart=args.chart, ascii_only=args.ascii),
        )
    if not result.ok and stats.last_error and stats.requests == 0:
        print(f"shardnet bench: {stats.last_error}", file=sys.stderr)
    return EXIT_OK if result.ok else EXIT_FAILED


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="shardnet bench",
        description="Load generator and benchmark reports.",
    )
    parser.add_argument(
        "--log-level", default="warn", choices=("error", "warn", "info", "debug")
    )
    sub = parser.add_subparsers(dest="command", required=True, metavar="command")
    run = sub.add_parser(
        "run",
        help="run one load test",
        description="Run one load test and report like snbench.",
    )
    _add_run_options(run)
    run.set_defaults(handler=cmd_run)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as e:  # --help, or a usage error already printed
        return e.code if isinstance(e.code, int) else EXIT_USAGE
    configure_logging(args.log_level)
    handler: Callable[[argparse.Namespace], int] = args.handler
    try:
        return handler(args)
    except ConfigError as e:
        print(f"shardnet bench: {e}", file=sys.stderr)
        return EXIT_USAGE
    except (WorkerError, OSError) as e:
        print(f"shardnet bench: {e}", file=sys.stderr)
        return EXIT_FAILED
