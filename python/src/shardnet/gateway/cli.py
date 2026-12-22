# SPDX-License-Identifier: Apache-2.0
"""``shardnet gateway``: run the reverse proxy or check its config.

::

    shardnet gateway serve --config gateway.toml [--admin-port 9901]
    shardnet gateway check --config gateway.toml

``serve`` prints one machine-readable line once every socket is bound,
``listening gateway=<port> admin=<port>`` (several listener ports are
joined with commas, and ``admin=-`` means the admin API is disabled),
then runs until SIGINT or SIGTERM, when it stops accepting and lets
requests in flight finish for the configured ``drain`` time. SIGHUP
reloads the config file.

``check`` loads and validates the config exactly as ``serve`` would and
prints the route table in match order, which makes it suitable for CI
and for a pre-reload sanity check. Both exit with status 1 and a
one-line ``key: problem`` message on stderr when the config is invalid.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Sequence

from shardnet.common.errors import ConfigError
from shardnet.common.lifecycle import run_service
from shardnet.common.log import configure_logging

from .config import GatewayConfig, RouteConfig, load_config, with_admin_port
from .service import GatewayService

__all__ = ["build_parser", "main", "route_table"]


def _port(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not a port number: {text!r}") from None
    if not 0 <= value <= 65535:
        raise argparse.ArgumentTypeError("must be between 0 and 65535")
    return value


def build_parser() -> argparse.ArgumentParser:
    """The argument parser for ``shardnet gateway``."""
    parser = argparse.ArgumentParser(
        prog="shardnet gateway", description="HTTP reverse proxy and API gateway."
    )
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve", help="run the gateway")
    serve.add_argument("--config", required=True, help="TOML config file")
    serve.add_argument(
        "--admin-port",
        type=_port,
        default=None,
        help="serve the admin API on this port (0 picks one); enables it",
    )
    serve.add_argument("--log-level", default=None, help="debug, info, warn, error")
    serve.add_argument("--log-format", choices=("text", "json"), default="text")
    check = commands.add_parser("check", help="validate a config, print its routes")
    check.add_argument("--config", required=True, help="TOML config file")
    return parser


def _path_column(route: RouteConfig) -> str:
    if route.path is not None:
        return route.path
    prefix = (route.path_prefix or "/").rstrip("/")
    return f"{prefix}/*"


def _rewrite_column(route: RouteConfig) -> str:
    if route.strip_prefix:
        return "strip prefix"
    if route.rewrite_prefix is not None:
        return f"prefix -> {route.rewrite_prefix}"
    return "-"


def route_table(config: GatewayConfig) -> str:
    """The routes of ``config`` as an aligned text table, in match order."""
    upstreams = {up.name: up for up in config.upstreams}
    header = (
        "#",
        "ROUTE",
        "HOSTS",
        "METHODS",
        "PATH",
        "HEADERS",
        "REWRITE",
        "UPSTREAM",
    )
    rows = [header]
    for index, route in enumerate(config.routes, 1):
        up = upstreams[route.upstream]
        headers = ",".join(f"{k}={v}" for k, v in route.headers.items())
        rows.append(
            (
                str(index),
                route.name,
                ",".join(route.hosts) or "*",
                ",".join(route.methods) or "*",
                _path_column(route),
                headers or "-",
                _rewrite_column(route),
                f"{up.name} ({up.balancer}, {len(up.endpoints)} endpoints)",
            )
        )
    widths = [max(len(row[i]) for row in rows) for i in range(len(header))]
    lines = [
        "  ".join(cell.ljust(width) for cell, width in zip(row, widths, strict=True))
        for row in rows
    ]
    return "\n".join(line.rstrip() for line in lines)


def _summary(config: GatewayConfig) -> str:
    listeners = ", ".join(lc.address for lc in config.listeners)
    admin = config.admin.address if config.admin.enabled else "disabled"
    return (
        f"config ok: {len(config.routes)} route(s), "
        f"{len(config.upstreams)} upstream(s)\n"
        f"listeners: {listeners}\nadmin: {admin}"
    )


async def _serve(args: argparse.Namespace, config: GatewayConfig) -> int:
    service = GatewayService(config, config_path=args.config, reload_on_sighup=True)

    def ready() -> None:
        ports = ",".join(str(port) for port in service.ports)
        admin = service.admin_port
        print(f"listening gateway={ports} admin={admin or '-'}", flush=True)

    await run_service(service, drain=config.drain, on_ready=ready)
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point for ``shardnet gateway``."""
    arguments = list(sys.argv[1:] if argv is None else argv)
    args = build_parser().parse_args(arguments)
    try:
        config = load_config(args.config)
    except (ConfigError, OSError) as e:
        print(f"shardnet gateway: {e}", file=sys.stderr)
        return 1
    if args.command == "check":
        print(_summary(config))
        print()
        print(route_table(config))
        return 0
    if args.admin_port is not None:
        config = with_admin_port(config, args.admin_port)
    configure_logging(args.log_level, args.log_format)
    try:
        return asyncio.run(_serve(args, config))
    except OSError as e:
        # Typically the listen address is taken; say so without a traceback.
        print(f"shardnet gateway: cannot start the gateway: {e}", file=sys.stderr)
        return 1
