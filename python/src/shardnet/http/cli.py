# SPDX-License-Identifier: Apache-2.0
"""``shardnet http``: serve static files, a health check and a WebSocket echo.

::

    shardnet http serve --port 8080 --root ./public --listing --access-log
    shardnet http serve --port 8080 --workers 4

Once the listening socket is ready one machine-readable line goes to
stdout, ``listening http=<port>``, and the server runs until SIGINT or
SIGTERM, when it stops accepting and drains in-flight requests.

With ``--workers N`` the command starts ``N - 1`` extra processes that
bind the same port with SO_REUSEPORT, so the kernel spreads connections
across them. The first process serves too and supervises the others:
it prints the listening line once every worker is ready and forwards
shutdown to them. Workers watch a pipe from the supervisor and drain
on their own if it goes away.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import os
import signal
import sys
from collections.abc import Sequence

from shardnet.common.lifecycle import Service, ShutdownSignal, run_service
from shardnet.common.log import configure_logging, get_logger, set_worker_tag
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

#: How long a worker may take to report that it is listening.
WORKER_START_TIMEOUT = 15.0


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


def _positive(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not an integer: {text!r}") from None
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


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
        "--workers", type=_positive, default=1, help="processes sharing the port"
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
    # Set by the supervisor when it starts the extra workers.
    serve.add_argument("--worker-tag", default=None, help=argparse.SUPPRESS)
    return parser


class _Supervisor:
    """Serves on the shared socket and runs the extra worker processes."""

    def __init__(
        self, server: HttpServer, argv: Sequence[str], workers: int, port: int
    ) -> None:
        self.server = server
        self.argv = list(argv)
        self.workers = workers
        self.port = port
        self.children: list[asyncio.subprocess.Process] = []
        self.stopping = False
        self._watchers: set[asyncio.Task[None]] = set()

    def _child_argv(self, index: int) -> list[str]:
        # Later options win in argparse, so the overrides go last.
        return [
            sys.executable,
            "-m",
            "shardnet",
            "http",
            *self.argv,
            "--port",
            str(self.port),
            "--workers",
            "1",
            "--worker-tag",
            f"w{index}",
        ]

    async def _spawn(self, index: int) -> None:
        child = await asyncio.create_subprocess_exec(
            *self._child_argv(index),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
        )
        self.children.append(child)
        if child.stdout is None:  # pragma: no cover - PIPE always gives one
            raise RuntimeError("worker has no stdout")
        line = await asyncio.wait_for(child.stdout.readline(), WORKER_START_TIMEOUT)
        if not line.startswith(b"listening "):
            raise RuntimeError(f"worker w{index} failed to start")
        watcher = asyncio.create_task(self._watch(index, child))
        self._watchers.add(watcher)
        watcher.add_done_callback(self._watchers.discard)

    async def _watch(self, index: int, child: asyncio.subprocess.Process) -> None:
        code = await child.wait()
        if not self.stopping:
            log.warning("worker w%d (pid %d) exited with %d", index, child.pid, code)

    async def start(self) -> None:
        await self.server.start()
        try:
            await asyncio.gather(*(self._spawn(i) for i in range(1, self.workers)))
        except BaseException:
            await self._stop_children(0.0)
            await self.server.stop(0.0)
            raise
        log.info("started %d worker process(es)", self.workers - 1)

    async def stop(self, drain: float) -> None:
        self.stopping = True
        await asyncio.gather(self.server.stop(drain), self._stop_children(drain))

    async def _stop_children(self, drain: float) -> None:
        async def reap(child: asyncio.subprocess.Process) -> None:
            if child.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    child.send_signal(signal.SIGTERM)
            try:
                await asyncio.wait_for(child.wait(), drain + 2.0)
            except TimeoutError:
                log.warning("worker pid %d did not exit, killing it", child.pid)
                with contextlib.suppress(ProcessLookupError):
                    child.kill()
                await child.wait()
            if child.stdin is not None:
                child.stdin.close()

        await asyncio.gather(*(reap(child) for child in self.children))


async def _watch_supervisor(shutdown: ShutdownSignal) -> None:
    """Trigger ``shutdown`` once stdin, the pipe from the supervisor, closes."""
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    transport, _ = await loop.connect_read_pipe(
        lambda: asyncio.StreamReaderProtocol(reader), sys.stdin
    )
    try:
        while await reader.read(4096):
            pass
    finally:
        transport.close()
    shutdown.trigger()


async def _serve(args: argparse.Namespace, argv: Sequence[str]) -> int:
    tag = args.worker_tag or "w0"
    app = build_app(
        root=args.root,
        listing=args.listing,
        with_access_log=args.access_log,
        worker=tag,
    )
    limits = Limits(max_body=args.max_body)
    config = ServerConfig(limits=limits, idle_timeout=args.idle_timeout)
    shared = args.workers > 1 or args.worker_tag is not None
    sock = bind_tcp(args.host, args.port, reuse_port=shared)
    port: int = sock.getsockname()[1]
    server = HttpServer(app, args.host, port, config=config, sock=sock)
    service: Service = server
    if args.workers > 1:
        service = _Supervisor(server, argv, args.workers, port)

    def ready() -> None:
        print(f"listening http={port}", flush=True)
        log.info("serving on %s:%d", args.host, port)

    shutdown = ShutdownSignal()
    watcher: asyncio.Task[None] | None = None
    if args.worker_tag is not None:
        watcher = asyncio.create_task(_watch_supervisor(shutdown))
    try:
        await run_service(service, drain=args.drain, on_ready=ready, shutdown=shutdown)
    finally:
        if watcher is not None:
            watcher.cancel()
            with contextlib.suppress(asyncio.CancelledError, OSError):
                await watcher
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point for ``shardnet http``."""
    arguments = list(sys.argv[1:] if argv is None else argv)
    args = build_parser().parse_args(arguments)
    configure_logging(args.log_level, args.log_format)
    if args.worker_tag is not None or args.workers > 1:
        set_worker_tag(args.worker_tag or "w0")
    if args.root is not None and not os.path.isdir(args.root):
        print(
            f"shardnet http: --root {args.root!r} is not a directory", file=sys.stderr
        )
        return 2
    try:
        return asyncio.run(_serve(args, arguments))
    except (OSError, RuntimeError) as e:
        print(f"shardnet http: {e}", file=sys.stderr)
        return 1
