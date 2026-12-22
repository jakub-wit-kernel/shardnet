# SPDX-License-Identifier: Apache-2.0
"""``shardnet http``: serve static files, a health check and a WebSocket echo.

::

    shardnet http serve --port 8080 --root ./public --listing --access-log

Once the listening socket is ready one machine-readable line goes to
stdout, ``listening http=<port>``, and the server runs until SIGINT or
SIGTERM, when it stops accepting and drains in-flight requests.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from collections.abc import Sequence

from shardnet.common.lifecycle import run_service
from shardnet.common.log import configure_logging, get_logger
from shardnet.common.netutil import bind_tcp
from shardnet.common.units import parse_duration, parse_size

from .compress import compression
from .httpd import HttpServer, ServerConfig
from .message import Handler, Request, Response
from .middleware import access_log, chain, request_id
from .parser import Limits
from .router import Router
from .static import StaticFiles
from .websocket import WebSocket, websocket_route

__all__ = ["build_app", "build_parser", "main"]

log = get_logger("http.cli")


def build_app(
    *,
    root: str | None = None,
    listing: bool = False,
    with_access_log: bool = False,
    worker: str = "w0",
    max_message: int = 1 << 20,
) -> Handler:
    """The application ``serve`` runs.

    ``/healthz`` answers with a small JSON document, ``/ws/echo`` echoes
    WebSocket messages, and every other path is looked up under ``root``
    (404 when no root is given).
    """
    router = Router()

    @router.get("/healthz")
    async def healthz(request: Request) -> Response:
        response = Response.json({"status": "ok", "worker": worker, "pid": os.getpid()})
        response.headers.set("Cache-Control", "no-store")
        return response

    @router.get("/ws/echo")
    @websocket_route(max_message=max_message)
    async def ws_echo(ws: WebSocket, request: Request) -> None:
        async for message in ws:
            await ws.send(message)

    static = StaticFiles(root, listing=listing) if root is not None else None

    async def app(request: Request) -> Response:
        if router.resolve(request) is not None or static is None:
            return await router(request)
        return await static(request)

    middleware = [request_id()]
    if with_access_log:
        middleware.insert(0, access_log())
    middleware.append(compression())
    return chain(app, *middleware)


def _size(text: str) -> int:
    try:
        return parse_size(text)
    except ValueError as e:
        raise argparse.ArgumentTypeError(str(e)) from None


def _duration(text: str) -> float:
    try:
        return parse_duration(text)
    except ValueError as e:
        raise argparse.ArgumentTypeError(str(e)) from None


def build_parser() -> argparse.ArgumentParser:
    """The argument parser for ``shardnet http``."""
    parser = argparse.ArgumentParser(
        prog="shardnet http", description="HTTP/1.1 and WebSocket server."
    )
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser(
        "serve", help="serve static files, /healthz and /ws/echo"
    )
    serve.add_argument("--host", default="127.0.0.1", help="address to bind")
    serve.add_argument("--port", type=int, default=8080, help="port (0 picks one)")
    serve.add_argument("--root", help="directory of static files to serve")
    serve.add_argument(
        "--listing", action="store_true", help="list directories without an index"
    )
    serve.add_argument(
        "--access-log", action="store_true", help="log one line per request"
    )
    serve.add_argument(
        "--drain", type=_duration, default=5.0, help="graceful shutdown budget"
    )
    serve.add_argument(
        "--idle-timeout", type=_duration, default=30.0, help="keep-alive idle limit"
    )
    serve.add_argument(
        "--max-body", type=_size, default=1 << 20, help="largest request body"
    )
    serve.add_argument("--log-level", default=None, help="debug, info, warn, error")
    serve.add_argument("--log-format", choices=("text", "json"), default="text")
    return parser


async def _serve(args: argparse.Namespace) -> int:
    app = build_app(
        root=args.root,
        listing=args.listing,
        with_access_log=args.access_log,
    )
    limits = Limits(max_body=args.max_body)
    config = ServerConfig(limits=limits, idle_timeout=args.idle_timeout)
    sock = bind_tcp(args.host, args.port, reuse_port=False)
    port: int = sock.getsockname()[1]
    server = HttpServer(app, args.host, port, config=config, sock=sock)

    def ready() -> None:
        print(f"listening http={port}", flush=True)
        log.info("serving on %s:%d", args.host, port)

    await run_service(server, drain=args.drain, on_ready=ready)
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point for ``shardnet http``."""
    arguments = list(sys.argv[1:] if argv is None else argv)
    args = build_parser().parse_args(arguments)
    configure_logging(args.log_level, args.log_format)
    if args.root is not None and not os.path.isdir(args.root):
        print(
            f"shardnet http: --root {args.root!r} is not a directory", file=sys.stderr
        )
        return 2
    try:
        return asyncio.run(_serve(args))
    except (OSError, RuntimeError) as e:
        print(f"shardnet http: {e}", file=sys.stderr)
        return 1
