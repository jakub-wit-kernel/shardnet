# SPDX-License-Identifier: Apache-2.0
"""``shardnet dns``: run a DNS server or query one.

``shardnet dns serve`` answers authoritatively for ``--zone`` files and
forwards other recursive queries to ``--forward`` upstreams. Once both
UDP and TCP listen it prints ``listening dns=<port>``; SIGHUP reloads
the zone files (keeping the old data if the new files are broken), and
SIGINT or SIGTERM drain it.

``shardnet dns check-zone`` parses and validates zone files without
serving them, which is what to run before sending a server SIGHUP.

``shardnet dns query`` takes dig's argument style, so muscle memory
works::

    shardnet dns query www.example.com AAAA @127.0.0.1:5353 +short

Exit status follows dig: 0 when a response arrived (whatever its
rcode), 9 when no server answered, 2 for usage errors.
"""

from __future__ import annotations

import argparse
import asyncio
import ipaddress
import signal
import sys
import time
from collections.abc import Sequence
from dataclasses import dataclass

from shardnet.common.lifecycle import run_service
from shardnet.common.log import configure_logging
from shardnet.common.netutil import parse_address

from .client import StubResolver
from .constants import RRType, type_from_text
from .dig import format_message, format_short
from .errors import DnsError, TextError, ZoneError
from .name import Name, reverse_name
from .service import DnsConfig, DnsService, ZoneSource
from .transport import QueryError, Server
from .zone import load_zone

__all__ = ["main"]

EXIT_NO_REPLY = 9


@dataclass
class QueryArgs:
    name: Name
    rrtype: int
    server: Server
    tcp: bool = False
    short: bool = False
    edns: bool = True
    time_limit: float = 2.0
    tries: int = 2


def _server(text: str) -> Server:
    address = parse_address(text, default_port=53)
    try:
        ipaddress.ip_address(address.host)
    except ValueError:
        raise ValueError(
            f"server must be an IP address, got {address.host!r}"
        ) from None
    return Server(address.host, address.port)


def parse_query_words(words: Sequence[str], reverse: str | None = None) -> QueryArgs:
    """Interpret dig-style words: NAME [TYPE] @SERVER[:PORT] [+option].

    With ``reverse`` (dig's ``-x``) the question is the PTR record of
    that address and the words give only the server and options.
    """
    positional: list[str] = []
    server: Server | None = None
    options = {"tcp": False, "short": False, "edns": True}
    for word in words:
        if word.startswith("@"):
            server = _server(word[1:])
        elif word.startswith("+"):
            option = word[1:].lower()
            negate = option.startswith("no")
            key = option[2:] if negate else option
            if key not in options:
                raise ValueError(f"unknown option {word}")
            options[key] = not negate
        else:
            positional.append(word)
    if server is None:
        raise ValueError("a server is required: @ADDRESS[:PORT]")
    try:
        if reverse is not None:
            if positional:
                raise ValueError("-x replaces NAME and TYPE")
            return QueryArgs(reverse_name(reverse), RRType.PTR, server, **options)
        if not positional or len(positional) > 2:
            raise ValueError("expected NAME and an optional TYPE")
        name = Name.from_text(positional[0])
    except TextError as e:
        raise ValueError(str(e)) from None
    rrtype = type_from_text(positional[1]) if len(positional) == 2 else RRType.A
    return QueryArgs(name, rrtype, server, **options)


async def _query(args: QueryArgs) -> int:
    resolver = StubResolver(
        [args.server],
        timeout=args.time_limit,
        attempts=args.tries,
        tcp=args.tcp,
        edns_payload=1232 if args.edns else None,
    )
    started = time.monotonic()
    try:
        response = await resolver.query(args.name, args.rrtype)
    except QueryError as e:
        print(f";; no reply: {e}", file=sys.stderr)
        return EXIT_NO_REPLY
    if args.short:
        text = format_short(response)
        if text:
            print(text)
        return 0
    elapsed = int((time.monotonic() - started) * 1000)
    print(format_message(response))
    print()
    print(f";; Query time: {elapsed} msec")
    transport = "tcp" if args.tcp else "udp"
    print(f";; SERVER: {args.server.host}#{args.server.port}({transport})")
    return 0


def _add_query_parser(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    p = sub.add_parser(
        "query",
        help="send one query and print the answer like dig",
        description="NAME [TYPE] @SERVER[:PORT] [+tcp] [+short] [+noedns], "
        "or -x ADDRESS @SERVER for a reverse lookup",
    )
    p.add_argument("words", nargs="*", metavar="ARG", help="dig-style arguments")
    p.add_argument("-x", dest="reverse", metavar="ADDRESS", help="reverse lookup")
    p.add_argument("--timeout", type=float, default=2.0, help="seconds per try")
    p.add_argument("--tries", type=int, default=2, help="tries before giving up")


def _add_serve_parser(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    p = sub.add_parser("serve", help="run an authoritative and/or forwarding server")
    p.add_argument("--host", default="127.0.0.1", help="address to listen on")
    p.add_argument("--port", type=int, default=53, help="UDP and TCP port (0: any)")
    p.add_argument(
        "--zone",
        action="append",
        default=[],
        metavar="[ORIGIN=]FILE",
        help="zone file to serve (repeatable)",
    )
    p.add_argument(
        "--forward",
        action="append",
        default=[],
        metavar="ADDR[:PORT]",
        help="upstream resolver for other names (repeatable)",
    )
    p.add_argument("--cache-size", type=int, default=10000, help="cache entries")
    p.add_argument("--min-ttl", type=int, default=0, help="lower TTL bound in cache")
    p.add_argument(
        "--max-ttl", type=int, default=86400, help="upper TTL bound in cache"
    )
    p.add_argument(
        "--upstream-timeout", type=float, default=2.0, help="seconds per upstream try"
    )
    p.add_argument(
        "--randomize-case",
        action="store_true",
        help="send upstream questions in random letter case (DNS 0x20)",
    )
    p.add_argument(
        "--max-negative-ttl", type=int, default=3600, help="cap for cached NXDOMAIN"
    )
    p.add_argument(
        "--udp-payload", type=int, default=1232, help="largest EDNS UDP response"
    )
    p.add_argument(
        "--rate-limit",
        type=float,
        default=0.0,
        help="UDP responses per second per client network (0: off)",
    )
    p.add_argument("--rate-burst", type=int, default=None, help="rate limit burst")
    p.add_argument("--drain", type=float, default=5.0, help="seconds to drain on stop")
    p.add_argument("--log-level", default="info", help="error, warn, info or debug")


def _serve_config(parser: argparse.ArgumentParser, ns: argparse.Namespace) -> DnsConfig:
    if not ns.zone and not ns.forward:
        parser.error("give at least one --zone or --forward")
    if ns.cache_size < 1 or not 0 <= ns.min_ttl <= ns.max_ttl:
        parser.error("need --cache-size >= 1 and 0 <= --min-ttl <= --max-ttl")
    try:
        return DnsConfig(
            host=ns.host,
            port=ns.port,
            zones=[ZoneSource.parse(text) for text in ns.zone],
            forwarders=[_server(text) for text in ns.forward],
            cache_size=ns.cache_size,
            min_ttl=ns.min_ttl,
            max_ttl=ns.max_ttl,
            max_negative_ttl=ns.max_negative_ttl,
            upstream_timeout=ns.upstream_timeout,
            randomize_case=ns.randomize_case,
            udp_payload=ns.udp_payload,
            rate_limit=ns.rate_limit,
            rate_burst=ns.rate_burst,
        )
    except ValueError as e:
        parser.error(str(e))


async def _serve(service: DnsService, drain: float) -> None:
    loop = asyncio.get_running_loop()
    reloads: set[asyncio.Task[bool]] = set()

    def reload() -> None:
        task = loop.create_task(service.reload())
        reloads.add(task)
        task.add_done_callback(reloads.discard)

    def ready() -> None:
        # Installed only once serving: a SIGHUP before then has nothing
        # to reload and keeps its default meaning.
        loop.add_signal_handler(signal.SIGHUP, reload)
        print(f"listening dns={service.port}", flush=True)

    try:
        await run_service(service, drain=drain, on_ready=ready)
    finally:
        loop.remove_signal_handler(signal.SIGHUP)
        for task in reloads:
            task.cancel()


def _run_serve(parser: argparse.ArgumentParser, ns: argparse.Namespace) -> int:
    config = _serve_config(parser, ns)
    configure_logging(ns.log_level)
    try:
        service = DnsService(config)
    except ValueError as e:
        parser.error(str(e))
    try:
        asyncio.run(_serve(service, ns.drain))
    except (DnsError, OSError) as e:
        print(f"shardnet dns: {e}", file=sys.stderr)
        return 1
    return 0


def _add_check_parser(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    p = sub.add_parser("check-zone", help="parse and validate zone files")
    p.add_argument("zones", nargs="+", metavar="[ORIGIN=]FILE", help="zone files")
    p.add_argument(
        "--print", action="store_true", help="print each zone in canonical form"
    )


def _run_check(ns: argparse.Namespace) -> int:
    failed = 0
    for text in ns.zones:
        try:
            source = ZoneSource.parse(text)
            zone = load_zone(source.path, source.origin)
        except ZoneError as e:
            failed += 1
            print(f"{text}: zone {e.origin} is invalid:", file=sys.stderr)
            for problem in e.problems:
                print(f"  {problem}", file=sys.stderr)
            continue
        except (DnsError, OSError) as e:
            failed += 1
            print(f"{text}: {e}", file=sys.stderr)
            continue
        if ns.print:
            print(zone.to_text(), end="")
        else:
            print(
                f"{text}: zone {zone.origin} serial {zone.serial}, {len(zone)} records"
            )
    return 1 if failed else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="shardnet dns", description="Run a DNS server or query one."
    )
    sub = parser.add_subparsers(dest="command", required=True)
    _add_serve_parser(sub)
    _add_query_parser(sub)
    _add_check_parser(sub)
    return parser


def _run_query(parser: argparse.ArgumentParser, ns: argparse.Namespace) -> int:
    try:
        args = parse_query_words(ns.words, ns.reverse)
    except ValueError as e:
        parser.error(str(e))
    if ns.tries < 1 or ns.timeout <= 0:
        parser.error("--tries must be >= 1 and --timeout > 0")
    args.time_limit = ns.timeout
    args.tries = ns.tries
    return asyncio.run(_query(args))


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    ns = parser.parse_args(argv)
    if ns.command == "serve":
        return _run_serve(parser, ns)
    if ns.command == "check-zone":
        return _run_check(ns)
    return _run_query(parser, ns)
