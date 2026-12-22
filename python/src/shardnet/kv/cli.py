# SPDX-License-Identifier: Apache-2.0
"""``shardnet kv``: run the key-value server and talk to it from the shell.

Commands::

    shardnet kv serve [--host H] [--port P] [--config FILE] [--dir DIR]
                      [--appendonly] [--maxmemory SIZE]
                      [--maxmemory-policy POLICY] [--requirepass PASS]
    shardnet kv cli [-h HOST] [-p PORT] [-a PASS] [-n DB] [--resp3]
                    [--raw | --no-raw] [command [arg ...]]

``serve`` settings come from, lowest precedence first: defaults, the
TOML file (keys are the setting names, e.g. ``maxmemory_policy``),
``SHARDNET_KV_*`` environment variables and flags. Once listening it
prints ``listening kv=<port>`` on stdout, then runs until SIGINT or
SIGTERM, lets clients finish, and syncs the AOF (and saves a snapshot
if save points are set) before exiting.

``cli`` behaves like redis-cli: with a command it runs it once and
prints the reply; without one it reads commands from stdin, with a
prompt when stdin is a terminal. Replies are formatted for humans when
stdout is a terminal (``1) "a"``, ``(integer) 3``, ``(nil)``) and printed
raw otherwise; ``--raw`` and ``--no-raw`` force either. Text reports
(INFO, CLIENT LIST, CLIENT INFO) are always printed as is. SUBSCRIBE and
PSUBSCRIBE stream messages until interrupted.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import importlib
import os
import sys
from collections.abc import Callable, Sequence
from typing import IO, Any

from shardnet.common.config import build, env_overrides, load_toml, merge
from shardnet.common.errors import ConfigError, ProtocolError, ShardnetError
from shardnet.common.lifecycle import ShutdownSignal, run_service
from shardnet.common.log import configure_logging
from shardnet.common.netutil import format_address

from .client import KVClient
from .config import KVConfig
from .evict import POLICIES
from .parser import split_args
from .resp import (
    NULL_ARRAY,
    Attributed,
    BigNumber,
    ReplyError,
    RespSet,
    SimpleString,
    VerbatimString,
    format_double,
)
from .server import KVServer

__all__ = ["build_parser", "load_config", "main", "render"]

ENV_PREFIX = "SHARDNET_KV"
_SUBSCRIBE = frozenset({b"subscribe", b"psubscribe"})


# -- reply formatting ---------------------------------------------------------


_ESCAPES = {
    ord("\\"): "\\\\",
    ord('"'): '\\"',
    ord("\n"): "\\n",
    ord("\r"): "\\r",
    ord("\t"): "\\t",
    ord("\a"): "\\a",
    ord("\b"): "\\b",
}


def quote(data: bytes) -> str:
    """``data`` as redis-cli shows a bulk string: quoted, non-ASCII escaped."""
    out = ['"']
    for b in data:
        if b in _ESCAPES:
            out.append(_ESCAPES[b])
        elif 32 <= b < 127:
            out.append(chr(b))
        else:
            out.append(f"\\x{b:02x}")
    out.append('"')
    return "".join(out)


def _items(value: Any) -> list[Any]:
    if isinstance(value, dict):
        return list(value.items())
    return list(value)


def _tty_lines(value: Any) -> list[str]:
    if isinstance(value, Attributed):
        value = value.value
    if isinstance(value, ReplyError):
        return [f"(error) {value.message}"]
    if value is None or value is NULL_ARRAY:
        return ["(nil)"]
    if isinstance(value, SimpleString):
        return [value.decode("utf-8", "replace")]
    if isinstance(value, VerbatimString):
        return value.data.decode("utf-8", "replace").splitlines() or [""]
    if isinstance(value, bool):
        return ["(true)" if value else "(false)"]
    if isinstance(value, BigNumber):
        return [f"(big number) {int(value)}"]
    if isinstance(value, int):
        return [f"(integer) {value}"]
    if isinstance(value, float):
        return [f"(double) {format_double(value).decode()}"]
    if isinstance(value, bytes):
        return [quote(value)]
    items = _items(value)
    if not items:
        if isinstance(value, dict):
            return ["(empty hash)"]
        return ["(empty set)" if isinstance(value, RespSet) else "(empty array)"]
    mark = (
        "#" if isinstance(value, dict) else "~" if isinstance(value, RespSet) else ")"
    )
    width = len(str(len(items)))
    lines: list[str] = []
    for i, item in enumerate(items, 1):
        label = f"{i:>{width}}{mark} "
        element = item
        if isinstance(value, dict):
            key, element = item
            label += _tty_lines(key)[0] + " => "
        child = _tty_lines(element)
        lines.append(label + child[0])
        lines += [" " * len(label) + line for line in child[1:]]
    return lines


def _raw_lines(value: Any) -> list[bytes]:
    if isinstance(value, Attributed):
        value = value.value
    if isinstance(value, ReplyError):
        return [value.message.encode()]
    if value is None or value is NULL_ARRAY:
        return [b""]
    if isinstance(value, VerbatimString):
        return [value.data]
    if isinstance(value, bool):
        return [b"1" if value else b"0"]
    if isinstance(value, int):
        return [b"%d" % value]
    if isinstance(value, float):
        return [format_double(value)]
    if isinstance(value, bytes):
        return [bytes(value)]
    lines: list[bytes] = []
    for item in _items(value):
        for part in item if isinstance(value, dict) else (item,):
            lines += _raw_lines(part)
    return lines


def render(value: Any, *, raw: bool) -> bytes:
    """A reply as redis-cli prints it, without the final newline."""
    if raw:
        return b"\n".join(_raw_lines(value))
    return "\n".join(_tty_lines(value)).encode()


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
    stop = ShutdownSignal()
    server = KVServer(config, on_shutdown=stop.trigger)

    def ready() -> None:
        print(f"listening kv={server.port}", flush=True)

    try:
        asyncio.run(
            run_service(server, drain=args.drain, on_ready=ready, shutdown=stop)
        )
    except (ShardnetError, OSError) as e:
        print(f"shardnet kv: {e}", file=sys.stderr)
        return 1
    return 0


# -- cli ----------------------------------------------------------------------


def _is_report(argv: list[bytes]) -> bool:
    """Commands whose reply is a text report, shown as is (as redis-cli does)."""
    name = argv[0].lower()
    if name == b"info":
        return True
    return (
        name == b"client" and len(argv) >= 2 and argv[1].lower() in (b"list", b"info")
    )


class _Repl:
    """Runs commands for ``shardnet kv cli`` and prints their replies."""

    def __init__(
        self, client: KVClient, args: argparse.Namespace, out: IO[bytes]
    ) -> None:
        self.client = client
        self.args = args
        self.out = out
        self.db = args.db
        self.raw = args.raw if args.raw is not None else not out.isatty()

    def print(self, value: Any, *, raw: bool = False) -> None:
        self.out.write(render(value, raw=raw or self.raw) + b"\n")
        self.out.flush()

    @property
    def prompt(self) -> str:
        where = format_address(self.args.host, self.args.port)
        return f"{where}[{self.db}]> " if self.db else f"{where}> "

    async def run(self, argv: list[bytes]) -> bool:
        """Run one command; False if the reply was an error."""
        name = argv[0].lower()
        if name in _SUBSCRIBE:
            await self.stream(argv)
            return True
        try:
            reply = await self.client.execute(*argv)
        except ReplyError as e:
            reply = e
        except ConnectionError:
            if name != b"shutdown":
                raise
            # A successful SHUTDOWN has no reply: the server just goes away.
            return True
        self.print(reply, raw=_is_report(argv) and not isinstance(reply, ReplyError))
        if name == b"select" and reply == b"OK":
            self.db = int(argv[1])
        return not isinstance(reply, ReplyError)

    async def stream(self, argv: list[bytes]) -> None:
        """Print every frame after SUBSCRIBE until interrupted or closed."""
        if not self.raw:
            self.out.write(b"Reading messages... (press Ctrl-C to quit)\n")
        frames: asyncio.Queue[Any] = asyncio.Queue(1024)
        self.client.subscribe_mode(frames.put)
        self.client.send([argv], expect=False)
        async with ShutdownSignal() as stop:
            while not stop.is_set() and not self.client.closed:
                getter = asyncio.ensure_future(frames.get())
                stopper = asyncio.ensure_future(stop.wait())
                closer = asyncio.ensure_future(self.client.wait_closed())
                done, pending = await asyncio.wait(
                    {getter, stopper, closer}, return_when=asyncio.FIRST_COMPLETED
                )
                for task in pending:
                    task.cancel()
                if getter in done:
                    self.print(getter.result())

    async def interactive(self, lines: Callable[[str], str]) -> int:
        """Read commands until EOF; ``lines`` is ``input`` or a stand-in."""
        loop = asyncio.get_running_loop()
        status = 0
        while not self.client.closed:
            prompt = self.prompt if sys.stdin.isatty() else ""
            try:
                line = await loop.run_in_executor(None, lines, prompt)
            except EOFError:
                break
            try:
                argv = split_args(os.fsencode(line))
            except ValueError:
                print("Invalid argument(s)", file=sys.stderr)
                continue
            if not argv:
                continue
            if argv[0].lower() in (b"quit", b"exit"):
                break
            if not await self.run(argv):
                status = 1
        return status


async def _cli(args: argparse.Namespace) -> int:
    where = format_address(args.host, args.port)
    try:
        client = await KVClient.connect(
            args.host,
            args.port,
            password=args.password,
            db=args.db,
            protocol=3 if args.resp3 else 2,
            connect_timeout=args.timeout,
        )
    except (OSError, TimeoutError) as e:
        reason = getattr(e, "strerror", None) or str(e) or "timed out"
        print(f"Could not connect to {where}: {reason}", file=sys.stderr)
        return 1
    except ReplyError as e:
        print(f"(error) {e.message}", file=sys.stderr)
        return 1
    async with client:
        repl = _Repl(client, args, sys.stdout.buffer)
        try:
            if args.command:
                ok = await repl.run([os.fsencode(a) for a in args.command])
                return 0 if ok else 1
            return await repl.interactive(input)
        except (ConnectionError, ProtocolError) as e:
            print(f"Error: {e}", file=sys.stderr)
            return 1


def _cmd_cli(args: argparse.Namespace) -> int:
    with contextlib.suppress(ImportError):
        # Importing it is what gives input() line editing and history.
        importlib.import_module("readline")
    try:
        return asyncio.run(_cli(args))
    except KeyboardInterrupt:
        return 130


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

    cli = sub.add_parser("cli", help="run commands, like redis-cli", add_help=False)
    cli.add_argument("--help", action="help", help="show this help and exit")
    cli.add_argument("-h", "--host", default="127.0.0.1", help="server host")
    cli.add_argument("-p", "--port", type=int, default=6379, help="server port")
    cli.add_argument("-a", "--password", help="password to AUTH with")
    cli.add_argument("-n", "--db", type=int, default=0, help="database number")
    cli.add_argument("--resp3", action="store_true", help="use RESP3 (HELLO 3)")
    cli.add_argument(
        "--timeout", type=float, default=10.0, help="connect timeout in seconds"
    )
    raw = cli.add_mutually_exclusive_group()
    raw.add_argument(
        "--raw", dest="raw", action="store_true", default=None, help="raw replies"
    )
    raw.add_argument(
        "--no-raw", dest="raw", action="store_false", help="formatted replies"
    )
    cli.add_argument("command", nargs=argparse.REMAINDER, help="command to run")
    cli.set_defaults(func=_cmd_cli)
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
