# SPDX-License-Identifier: Apache-2.0
"""``shardnet bench``: run a load test, a scenario matrix, or compare runs.

``matrix`` runs a TOML scenario (see ``docs/bench.md``) and exits 1 if a
row failed, had errors, or the target did not shut down cleanly.
``compare`` exits 1 when a threshold is exceeded, so it can gate CI.

``run`` takes ``snbench``'s options (``--conns``, ``--depth``, ``--size``,
``--duration``, ``--warmup``) plus the protocol, the load model and the
output format. Like ``snbench`` it exits 1 when no request completed or
any error occurred, so scripts can rely on the status alone.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TypeVar

from shardnet.common.errors import ConfigError
from shardnet.common.log import configure_logging
from shardnet.common.units import parse_duration, parse_size

from .compare import (
    compare_runs,
    parse_min_delta,
    parse_threshold,
    render_comparison,
)
from .matrix import run_matrix
from .multiproc import WorkerError, run_processes
from .render import FORMATS, render, render_series_csv, render_text
from .result import RunResult, load_runs
from .scenario import load_scenario, select_runs, with_overrides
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
    out.add_argument(
        "--series-csv", type=Path, help="write the per-second series as CSV here"
    )
    out.add_argument("--name", default="", help="label for this run")
    out.add_argument(
        "--chart", action="store_true", help="add latency and throughput charts"
    )
    out.add_argument("--ascii", action="store_true", help="ASCII-only charts")
    out.add_argument(
        "--progress", action="store_true", help="print a line per second to stderr"
    )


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
    stats = run_processes(workload, progress=args.progress)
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
    if args.series_csv is not None:
        _write(args.series_csv, render_series_csv([result]))
    if not result.ok and stats.last_error and stats.requests == 0:
        print(f"shardnet bench: {stats.last_error}", file=sys.stderr)
    return EXIT_OK if result.ok else EXIT_FAILED


def _load_result_file(path: Path) -> list[RunResult]:
    try:
        return load_runs(json.loads(path.read_text(encoding="utf-8")))
    except OSError as e:
        raise ConfigError(str(path), e.strerror or str(e)) from None
    except ValueError as e:
        raise ConfigError(str(path), f"not a bench result: {e}") from None


def cmd_compare(args: argparse.Namespace) -> int:
    thresholds = [parse_threshold(t) for t in args.threshold]
    min_deltas = dict(parse_min_delta(t) for t in args.min_delta)
    base = _load_result_file(args.base)
    new = _load_result_file(args.new)
    cmp = compare_runs(base, new, thresholds, min_deltas)
    if not cmp.deltas:
        print("shardnet bench: no runs in common to compare", file=sys.stderr)
        return EXIT_USAGE
    _write(args.output, render_comparison(cmp, args.format))
    if cmp.missing and not args.allow_missing:
        print(
            f"shardnet bench: {len(cmp.missing)} baseline run(s) missing from "
            f"{args.new} (use --allow-missing to accept)",
            file=sys.stderr,
        )
    return EXIT_FAILED if cmp.failed(allow_missing=args.allow_missing) else EXIT_OK


def _overrides(items: Sequence[str]) -> dict[str, str]:
    out = {}
    for item in items:
        key, sep, value = item.partition("=")
        if not sep or not key.strip():
            raise ConfigError(item, "expected KEY=VALUE, e.g. duration=1s")
        out[key.strip()] = value.strip()
    return out


def cmd_matrix(args: argparse.Namespace) -> int:
    scenario = load_scenario(args.scenario)
    if args.only is not None:
        scenario = select_runs(scenario, args.only)
    if args.repeat is not None:
        if not 1 <= args.repeat <= 100:
            raise ConfigError("--repeat", "must be between 1 and 100")
        scenario = dataclasses.replace(scenario, repeat=args.repeat)
    if args.set:
        scenario = with_overrides(scenario, _overrides(args.set))
    if args.dry_run:
        for run in scenario.runs:
            ref = run.port_ref()
            w = run.workload()
            port = f"{{{ref}}}" if ref else ("auto" if scenario.target else w.port)
            print(f"{run.name}: {w.label()} port={port} duration={w.duration:g}s")
        return EXIT_OK

    def progress(result: RunResult) -> None:
        if not args.quiet:
            print(f"== {result.name}")
            print(render_text(result, chart=args.chart, ascii_only=args.ascii))
            sys.stdout.flush()

    report = run_matrix(scenario, on_result=progress)
    markdown = report.to_markdown(series=not args.no_series)
    if args.output is not None:
        _write(args.output, markdown)
    elif not args.quiet:
        _write(None, markdown)
    if args.json is not None:
        _write(args.json, report.to_json())
    if args.series_csv is not None:
        _write(args.series_csv, render_series_csv(report.results))
    for name, reason in report.failures.items():
        print(f"shardnet bench: {name}: {reason}", file=sys.stderr)
    if report.target_error:
        print(f"shardnet bench: {report.target_error}", file=sys.stderr)
    return EXIT_OK if report.ok else EXIT_FAILED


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

    mx = sub.add_parser(
        "matrix",
        help="run a TOML scenario against a target server",
        description=(
            "Start the scenario's target, run every row, stop the target "
            "with a clean-exit check, and write a report."
        ),
    )
    mx.add_argument("scenario", type=Path, help="scenario TOML file")
    mx.add_argument("--output", type=Path, help="write the Markdown report here")
    mx.add_argument("--json", type=Path, help="write the JSON report here")
    mx.add_argument(
        "--series-csv", type=Path, help="write every run's per-second series as CSV"
    )
    mx.add_argument(
        "--set",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="override a setting in every run, e.g. duration=1s (repeatable)",
    )
    mx.add_argument(
        "--repeat", type=int, help="run every row N times and report the median"
    )
    mx.add_argument(
        "--only", metavar="REGEX", help="run only the rows whose name matches"
    )
    mx.add_argument("--dry-run", action="store_true", help="list the runs and exit")
    mx.add_argument("--quiet", action="store_true", help="no per-run output")
    mx.add_argument("--no-series", action="store_true", help="omit per-second tables")
    mx.add_argument("--chart", action="store_true", help="charts in per-run output")
    mx.add_argument("--ascii", action="store_true", help="ASCII-only charts")
    mx.set_defaults(handler=cmd_matrix)

    cmp = sub.add_parser(
        "compare",
        help="compare two JSON results",
        description="Compare two JSON results; exit 1 on a regression.",
    )
    cmp.add_argument("base", type=Path, help="baseline JSON (run or report)")
    cmp.add_argument("new", type=Path, help="new JSON (run or report)")
    cmp.add_argument(
        "--threshold",
        action="append",
        default=[],
        metavar="METRIC=LIMIT",
        help="allowed worsening, e.g. p99=10%%, rps=-5%%, errors=0 (repeatable)",
    )
    cmp.add_argument(
        "--min-delta",
        action="append",
        default=[],
        metavar="METRIC=AMOUNT",
        help="ignore smaller absolute changes, e.g. p99=20us (repeatable)",
    )
    cmp.add_argument(
        "--allow-missing",
        action="store_true",
        help="do not fail when baseline runs are missing from the new result",
    )
    cmp.add_argument("--format", choices=("text", "markdown"), default="text")
    cmp.add_argument("--output", type=Path, help="write the table here")
    cmp.set_defaults(handler=cmd_compare)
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
