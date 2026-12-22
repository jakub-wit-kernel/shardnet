# SPDX-License-Identifier: Apache-2.0
"""The ``shardnet mq`` command, run as a real subprocess."""

from __future__ import annotations

import asyncio
import os
import signal
import sys
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from shardnet.mq import cli
from shardnet.mq.admin import Admin
from shardnet.mq.errors import MQError

from .helpers import wait_for_async


async def run(
    *args: str, stdin: bytes = b"", env: dict[str, str] | None = None
) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "shardnet",
        "mq",
        *args,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env={**os.environ, **(env or {})},
    )
    async with asyncio.timeout(20):
        out, err = await proc.communicate(stdin)
    assert proc.returncode is not None
    return proc.returncode, out.decode(), err.decode()


class Server:
    def __init__(self, proc: asyncio.subprocess.Process, port: int) -> None:
        self.proc = proc
        self.port = port
        self.bootstrap = f"127.0.0.1:{port}"

    async def terminate(self) -> int:
        if self.proc.returncode is None:
            self.proc.send_signal(signal.SIGTERM)
        async with asyncio.timeout(10):
            return await self.proc.wait()


async def start_server(data: Path, *extra: str) -> Server:
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "shardnet",
        "mq",
        "--log-level",
        "warn",
        "serve",
        "--port",
        "0",
        "--data",
        str(data),
        *extra,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    assert proc.stdout is not None
    async with asyncio.timeout(10):
        line = (await proc.stdout.readline()).decode().strip()
    assert line.startswith("listening mq="), line
    return Server(proc, int(line.split("=", 1)[1]))


@pytest.fixture
async def server(tmp_path: Path) -> AsyncIterator[Server]:
    srv = await start_server(tmp_path / "data")
    yield srv
    await srv.terminate()


async def test_serve_prints_listening_and_drains_on_sigterm(tmp_path: Path) -> None:
    srv = await start_server(tmp_path / "data")
    assert srv.port > 0
    assert await srv.terminate() == 0
    assert (tmp_path / "data" / "topics").is_dir()


async def test_serve_reads_a_config_file(tmp_path: Path) -> None:
    config = tmp_path / "mq.toml"
    config.write_text(
        '[topic_defaults]\nsegment_bytes = "1MiB"\nfsync = "always"\n'
        "[groups]\nmax_size = 8\n"
    )
    srv = await start_server(tmp_path / "data", "--config", str(config))
    code, out, _ = await run("topics", "create", "t", "--bootstrap", srv.bootstrap)
    assert code == 0
    code, out, _ = await run("topics", "list", "--bootstrap", srv.bootstrap)
    assert "t " in out
    assert await srv.terminate() == 0


async def test_serve_rejects_bad_config(tmp_path: Path) -> None:
    config = tmp_path / "bad.toml"
    config.write_text("max_inflight = 0\n")
    code, _, err = await run("serve", "--port", "0", "--config", str(config))
    assert code == 2
    assert "max_inflight" in err


async def test_serve_reports_a_locked_data_dir(server: Server, tmp_path: Path) -> None:
    code, _, err = await run("serve", "--port", "0", "--data", str(tmp_path / "data"))
    assert code == 1
    assert "in use" in err


async def test_topics_create_list_delete(server: Server) -> None:
    b = ["--bootstrap", server.bootstrap]
    code, out, _ = await run(
        "topics",
        "create",
        "orders",
        "--partitions",
        "3",
        "--config",
        "retention_bytes=1MiB",
        *b,
    )
    assert (code, out.strip()) == (0, "created topic orders with 3 partition(s)")
    code, _, err = await run("topics", "create", "orders", *b)
    assert code == 1
    assert "TOPIC_ALREADY_EXISTS" in err
    code, out, _ = await run("topics", "list", *b)
    lines = out.strip().splitlines()
    assert lines[0].startswith("TOPIC")
    assert [line.split()[:2] for line in lines[1:]] == [
        ["orders", "0"],
        ["orders", "1"],
        ["orders", "2"],
    ]
    code, out, _ = await run("topics", "delete", "orders", *b)
    assert code == 0
    code, out, _ = await run("topics", "list", *b)
    assert out.strip().splitlines()[1:] == []


async def test_bootstrap_from_environment(server: Server) -> None:
    code, _, _ = await run(
        "topics", "create", "envtopic", env={"SHARDNET_MQ_BOOTSTRAP": server.bootstrap}
    )
    assert code == 0


async def test_unreachable_broker(tmp_path: Path) -> None:
    code, _, err = await run("topics", "list", "--bootstrap", "127.0.0.1:1")
    assert code == 1
    assert "NETWORK_ERROR" in err


def test_bad_arguments(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as info:
        cli.main(["topics", "create", "t", "--config", "novalue"])
    assert info.value.code == 2
    assert "KEY=VALUE" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        cli.main(["--log-level", "loud", "topics", "list"])
    with pytest.raises(SystemExit):
        cli.main([])


async def test_produce_and_consume_with_keys(server: Server) -> None:
    b = ["--bootstrap", server.bootstrap]
    assert (await run("topics", "create", "logs", "--partitions", "3", *b))[0] == 0
    lines = b"".join(b"user%d=event-%03d\n" % (i % 4, i) for i in range(60))
    code, _, err = await run("produce", "logs", "--parse-key", *b, stdin=lines)
    assert code == 0
    assert "produced 60 record(s)" in err

    code, out, _ = await run(
        "consume",
        "logs",
        "--group",
        "g",
        "--from-beginning",
        "--max",
        "60",
        "--print-key",
        *b,
    )
    assert code == 0
    got = out.splitlines()
    assert sorted(got) == sorted(f"user{i % 4}=event-{i:03d}" for i in range(60))
    # Each key lives in one partition, so its events arrive in order.
    for user in range(4):
        events = [line for line in got if line.startswith(f"user{user}=")]
        assert events == sorted(events)

    # The group committed its position: nothing new to read.
    code, out, _ = await run("consume", "logs", "--group", "g", "--timeout", "0.5", *b)
    assert (code, out) == (0, "")


async def test_consume_without_group_and_explicit_partition(server: Server) -> None:
    b = ["--bootstrap", server.bootstrap]
    await run("topics", "create", "plain", "--partitions", "2", *b)
    code, _, _ = await run(
        "produce",
        "plain",
        "--partition",
        "1",
        "--acks",
        "all",
        *b,
        stdin=b"first\nsecond\n",
    )
    assert code == 0
    code, out, _ = await run("consume", "plain", "--from-beginning", "--max", "2", *b)
    assert (code, out) == (0, "first\nsecond\n")


async def test_produce_to_a_missing_topic_fails(server: Server) -> None:
    code, _, err = await run(
        "produce", "nope", "--bootstrap", server.bootstrap, stdin=b"x\n"
    )
    assert code == 1
    assert "UNKNOWN_TOPIC_OR_PARTITION" in err


async def test_consume_stops_on_sigterm(server: Server) -> None:
    b = ["--bootstrap", server.bootstrap]
    await run("topics", "create", "quiet", *b)
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "shardnet",
        "mq",
        "consume",
        "quiet",
        "--group",
        "q",
        *b,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    # The signal handler is installed before the consumer joins its group.
    async with Admin(server.bootstrap) as admin:

        async def joined() -> bool:
            try:
                return bool((await admin.describe_group("q")).members)
            except MQError:
                return False

        await wait_for_async(joined)
    proc.send_signal(signal.SIGTERM)
    async with asyncio.timeout(10):
        assert await proc.wait() == 0


async def test_groups_list_and_describe_with_lag(server: Server) -> None:
    b = ["--bootstrap", server.bootstrap]
    await run("topics", "create", "jobs", "--partitions", "2", *b)
    await run("produce", "jobs", "--partition", "0", *b, stdin=b"a\nb\nc\nd\n")
    await run("produce", "jobs", "--partition", "1", *b, stdin=b"e\n")
    code, out, _ = await run(
        "consume", "jobs", "--group", "workers", "--from-beginning", "--max", "5", *b
    )
    assert code == 0
    await run("produce", "jobs", "--partition", "0", *b, stdin=b"f\ng\n")

    code, out, _ = await run("groups", "list", *b)
    assert code == 0
    assert out.splitlines()[1].split() == ["workers", "Empty"]

    code, out, _ = await run("groups", "describe", "workers", *b)
    assert code == 0
    lines = out.splitlines()
    assert lines[0].startswith("group workers: Empty")
    rows = [line.split() for line in lines[2:]]
    assert rows == [
        ["jobs", "0", "4", "6", "2", "-"],
        ["jobs", "1", "1", "1", "0", "-"],
    ]
    code, _, err = await run("groups", "describe", "nobody", *b)
    assert code == 1
    assert "GROUP_ID_NOT_FOUND" in err

    code, out, _ = await run("groups", "delete", "workers", *b)
    assert (code, out.strip()) == (0, "deleted group workers")
    code, out, _ = await run("groups", "list", *b)
    assert out.splitlines()[1:] == []
