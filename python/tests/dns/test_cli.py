# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
import sys
from collections.abc import AsyncIterator

import pytest

from shardnet.dns.authority import Authority
from shardnet.dns.cli import EXIT_NO_REPLY, main, parse_query_words
from shardnet.dns.constants import RRType
from shardnet.dns.name import Name
from shardnet.dns.server import DnsServer
from shardnet.dns.transport import Server
from shardnet.dns.zone import Zone
from shardnet.dns.zonefile import parse_zone_text

ZONE = """\
$ORIGIN example.com.
$TTL 300
@     SOA ns1 hostmaster 1 2 3 4 60
@     NS  ns1
ns1   A   192.0.2.53
www   A   192.0.2.1
www   A   192.0.2.2
"""


async def run_cli(*args: str) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "shardnet", "dns", *args,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )  # fmt: skip
    async with asyncio.timeout(15):
        out, err = await proc.communicate()
    assert proc.returncode is not None
    return proc.returncode, out.decode(), err.decode()


@pytest.fixture
async def server_port() -> AsyncIterator[int]:
    zone = Zone.from_records(Name.from_text("example.com."), parse_zone_text(ZONE))
    srv = DnsServer(Authority([zone]), "127.0.0.1", 0)
    await srv.start()
    yield srv.port
    await srv.stop(1)


def test_parse_query_words() -> None:
    args = parse_query_words(
        ["www.example.com", "aaaa", "@[::1]:5353", "+tcp", "+short"]
    )
    assert args.name == Name.from_text("www.example.com.")
    assert args.rrtype == RRType.AAAA
    assert args.server == Server("::1", 5353)
    assert (args.tcp, args.short, args.edns) == (True, True, True)
    defaults = parse_query_words(["@192.0.2.1", "example.com", "+noedns"])
    assert defaults.rrtype == RRType.A
    assert defaults.server == Server("192.0.2.1", 53)
    assert not defaults.edns


@pytest.mark.parametrize(
    ("words", "match"),
    [
        (["www.example.com"], "server is required"),
        (["@127.0.0.1"], "expected NAME"),
        (["a", "A", "extra", "@127.0.0.1"], "expected NAME"),
        (["a", "@localhost"], "must be an IP"),
        (["a", "@127.0.0.1", "+bogus"], "unknown option"),
        (["a", "BOGUS", "@127.0.0.1"], "unknown type"),
        (["a..b", "@127.0.0.1"], "empty label"),
        (["a", "@127.0.0.1:99999"], "port out of range"),
    ],
)
def test_bad_query_words(words: list[str], match: str) -> None:
    with pytest.raises(ValueError, match=match):
        parse_query_words(words)


def test_usage_errors_exit_2(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as info:
        main(["query", "www.example.com"])
    assert info.value.code == 2
    assert "server is required" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        main(["query", "--tries", "0", "a", "@127.0.0.1"])


async def test_query_prints_dig_output(server_port: int) -> None:
    code, out, _ = await run_cli(
        "query", "www.example.com", "A", f"@127.0.0.1:{server_port}"
    )
    assert code == 0
    assert "status: NOERROR" in out
    assert ";; flags: qr aa rd;" in out
    assert "www.example.com.\t\t300\tIN\tA\t192.0.2.1" in out
    assert f";; SERVER: 127.0.0.1#{server_port}(udp)" in out


async def test_query_short_over_tcp(server_port: int) -> None:
    code, out, _ = await run_cli(
        "query", "www.example.com", f"@127.0.0.1:{server_port}", "+tcp", "+short"
    )
    assert code == 0
    assert out.splitlines() == ["192.0.2.1", "192.0.2.2"]


async def test_query_nxdomain_still_exits_0(server_port: int) -> None:
    code, out, _ = await run_cli(
        "query", "nope.example.com", f"@127.0.0.1:{server_port}"
    )
    assert code == 0
    assert "status: NXDOMAIN" in out
    assert ";; AUTHORITY SECTION:" in out


async def test_query_without_reply_exits_9() -> None:
    import socket

    from shardnet.common.netutil import free_port

    port = free_port(kind=socket.SOCK_DGRAM)
    code, _, err = await run_cli(
        "query",
        "www.example.com",
        f"@127.0.0.1:{port}",
        "--timeout",
        "0.2",
        "--tries",
        "1",
    )
    assert code == EXIT_NO_REPLY
    assert "no reply" in err
