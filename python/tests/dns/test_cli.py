# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
import signal
import socket
import sys
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from shardnet.common.netutil import free_port
from shardnet.dns.authority import Authority
from shardnet.dns.cli import EXIT_NO_REPLY, main, parse_query_words
from shardnet.dns.constants import Flag, Rcode, RRType
from shardnet.dns.message import Message, Question
from shardnet.dns.name import Name
from shardnet.dns.server import DnsServer
from shardnet.dns.transport import Server, new_query_id, tcp_exchange, udp_exchange
from shardnet.dns.zone import Zone
from shardnet.dns.zonefile import parse_zone_text

from .fakes import FakeUpstream, answer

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


def test_reverse_query_words() -> None:
    args = parse_query_words(["@127.0.0.1", "+short"], reverse="192.0.2.1")
    assert args.name == Name.from_text("1.2.0.192.in-addr.arpa.")
    assert args.rrtype == RRType.PTR
    assert args.short
    with pytest.raises(ValueError, match="replaces NAME"):
        parse_query_words(["a.example", "@127.0.0.1"], reverse="192.0.2.1")
    with pytest.raises(ValueError, match="not an IP"):
        parse_query_words(["@127.0.0.1"], reverse="nope")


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


class ServeProcess:
    """A ``shardnet dns serve`` subprocess and the port it reported."""

    def __init__(self, proc: asyncio.subprocess.Process, port: int) -> None:
        self.proc = proc
        self.port = port

    @classmethod
    async def start(cls, *args: str) -> ServeProcess:
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "shardnet", "dns", "serve", "--port", "0", *args,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )  # fmt: skip
        assert proc.stdout is not None
        async with asyncio.timeout(15):
            line = (await proc.stdout.readline()).decode()
        assert line.startswith("listening dns="), line
        return cls(proc, int(line.split("=", 1)[1]))

    async def ask(self, name: str, tcp: bool = False) -> Message:
        query = Message(
            id=new_query_id(),
            flags=Flag.RD,
            questions=[Question(Name.from_text(name), RRType.A)],
        )
        server = Server("127.0.0.1", self.port)
        return await (tcp_exchange if tcp else udp_exchange)(query, server, 2)

    async def stop(self) -> int:
        if self.proc.returncode is None:
            self.proc.send_signal(signal.SIGTERM)
        async with asyncio.timeout(15):
            return await self.proc.wait()


@pytest.fixture
def zone_file(tmp_path: Path) -> Path:
    path = tmp_path / "example.zone"
    path.write_text(ZONE)
    return path


async def test_serve_answers_and_drains_on_sigterm(zone_file: Path) -> None:
    server = await ServeProcess.start("--zone", str(zone_file))
    try:
        udp = await server.ask("www.example.com.")
        tcp = await server.ask("www.example.com.", tcp=True)
        refused = await server.ask("www.example.org.")
    finally:
        code = await server.stop()
    assert code == 0
    assert Flag.AA in udp.flags
    assert len(udp.answer) == len(tcp.answer) == 2
    assert refused.rcode == Rcode.REFUSED


async def test_serve_forwards_with_cache(zone_file: Path) -> None:
    async with FakeUpstream(answer("www.example.org. 60 IN A 192.0.2.80")) as up:
        server = await ServeProcess.start(
            "--zone", f"example.com={zone_file}", "--forward", f"127.0.0.1:{up.port}",
            "--cache-size", "100",
        )  # fmt: skip
        try:
            first = await server.ask("www.example.org.")
            second = await server.ask("www.example.org.")
        finally:
            assert await server.stop() == 0
    assert first.answer[0].rdata.to_text() == "192.0.2.80"
    assert second.answer == first.answer
    assert len(up.received) == 1


async def test_serve_reports_a_bad_zone(tmp_path: Path) -> None:
    bad = tmp_path / "bad.zone"
    bad.write_text("$ORIGIN example.com.\n$TTL 1\nwww A 192.0.2.1\n")
    code, out, err = await run_cli("serve", "--port", "0", "--zone", str(bad))
    assert code == 1
    assert "0 SOA records" in err
    assert "listening" not in out


async def test_serve_needs_zones_or_upstreams() -> None:
    code, _, err = await run_cli("serve", "--port", "0")
    assert code == 2
    assert "--zone or --forward" in err


async def wait_for_address(server: ServeProcess, address: str) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 10
    while True:
        resp = await server.ask("www.example.com.")
        if resp.answer and resp.answer[0].rdata.to_text() == address:
            return
        assert loop.time() < deadline, "reload did not take effect"
        await asyncio.sleep(0.02)


def rewrite(path: Path, text: str) -> None:
    path.write_text(text)


async def wait_for_log(server: ServeProcess, text: str) -> None:
    assert server.proc.stderr is not None
    async with asyncio.timeout(10):
        while text not in (await server.proc.stderr.readline()).decode():
            pass


async def test_sighup_reloads_zones(zone_file: Path) -> None:
    server = await ServeProcess.start("--zone", str(zone_file))
    try:
        rewrite(zone_file, ZONE.replace("192.0.2.1\n", "192.0.2.111\n"))
        server.proc.send_signal(signal.SIGHUP)
        await wait_for_address(server, "192.0.2.111")
        # A broken edit is rejected and the previous data keeps answering.
        rewrite(zone_file, "garbage (\n")
        server.proc.send_signal(signal.SIGHUP)
        await wait_for_log(server, "zone reload failed")
        resp = await server.ask("www.example.com.")
        assert resp.answer[0].rdata.to_text() == "192.0.2.111"
    finally:
        assert await server.stop() == 0


def test_check_zone_ok(zone_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["check-zone", str(zone_file)]) == 0
    out = capsys.readouterr().out
    assert out == f"{zone_file}: zone example.com. serial 1, 5 records\n"


def test_check_zone_prints_canonical_text(
    zone_file: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["check-zone", "--print", str(zone_file)]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == "$ORIGIN example.com."
    assert "www\t300\tIN\tA\t192.0.2.2" in lines


def test_check_zone_reports_every_problem(
    tmp_path: Path, zone_file: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    bad = tmp_path / "bad.zone"
    bad.write_text(ZONE + "www CNAME other\n@ NS ns2\n")
    missing = tmp_path / "missing.zone"
    syntax = tmp_path / "syntax.zone"
    syntax.write_text("$ORIGIN example.com.\n$TTL 1\nwww A\n")
    assert (
        main(["check-zone", str(bad), str(missing), str(syntax), str(zone_file)]) == 1
    )
    captured = capsys.readouterr()
    assert "zone example.com. is invalid:" in captured.err
    assert "  CNAME at www.example.com. next to A" in captured.err
    assert "  name server ns2.example.com. has no address records" in captured.err
    assert "No such file" in captured.err
    assert "syntax.zone:3: A needs 1 field" in captured.err
    assert "serial 1" in captured.out


async def test_serve_with_tuning_flags(zone_file: Path) -> None:
    server = await ServeProcess.start(
        "--zone", str(zone_file), "--udp-payload", "4096", "--rate-limit", "1000",
        "--rate-burst", "100", "--max-negative-ttl", "60", "--log-level", "warn",
    )  # fmt: skip
    try:
        assert len((await server.ask("www.example.com.")).answer) == 2
    finally:
        assert await server.stop() == 0


async def test_serve_rejects_a_bad_payload_size(zone_file: Path) -> None:
    code, _, err = await run_cli(
        "serve", "--port", "0", "--zone", str(zone_file), "--udp-payload", "100"
    )
    assert code == 2
    assert "udp_payload" in err


async def test_reverse_query_against_a_ptr_zone(tmp_path: Path) -> None:
    path = tmp_path / "rev.zone"
    path.write_text(
        "$ORIGIN 2.0.192.in-addr.arpa.\n$TTL 60\n"
        "@ SOA ns.example.com. h.example.com. 1 2 3 4 5\n"
        "@ NS ns.example.com.\n1 PTR www.example.com.\n"
    )
    server = await ServeProcess.start("--zone", str(path))
    try:
        code, out, _ = await run_cli(
            "query", "-x", "192.0.2.1", f"@127.0.0.1:{server.port}", "+short"
        )
    finally:
        assert await server.stop() == 0
    assert code == 0
    assert out.strip() == "www.example.com."
