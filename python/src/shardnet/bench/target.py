# SPDX-License-Identifier: Apache-2.0
"""Start the server under test, learn its ports, and stop it cleanly.

This automates what ``scripts/e2e.sh`` does by hand. Two ways to learn
the ports are supported:

``listening``
    The server binds port 0 and prints a ready line such as
    ``listening tcp=41234 udp=41235``; every ``name=number`` pair on the
    first line matching ``ready_pattern`` becomes a named port.

``free``
    The command contains placeholders such as ``{port}`` or
    ``{udp_port}``. Each is replaced with a port that was free a moment
    ago (a UDP port when the name contains ``udp``). The server is ready
    when ``ready_pattern`` appears, or, with an empty pattern, when every
    TCP port accepts a connection.

Output goes to a log file rather than a pipe, so a chatty server can
never block on a full pipe while it is being benchmarked. Stopping sends
SIGTERM (or SIGINT), waits up to ``stop_timeout``, and treats a timeout,
an unexpected exit status or a missing ``stop_pattern`` as an unclean
shutdown: a benchmark is also a test that the server drains properly.
"""

from __future__ import annotations

import os
import re
import shutil
import signal
import socket
import string
import subprocess
import tempfile
import time
from pathlib import Path
from types import TracebackType

from shardnet.common.errors import ShardnetError
from shardnet.common.log import get_logger
from shardnet.common.netutil import free_port

from .scenario import TargetSpec

__all__ = ["Target", "TargetError", "placeholders"]

log = get_logger("bench")

_PORT_PAIR = re.compile(r"\b(\w+)=(\d{1,5})\b")
_POLL = 0.02
_MAX_LOG_SCAN = 1 << 20


class TargetError(ShardnetError):
    """The target failed to start, died, or did not stop cleanly."""


def placeholders(args: tuple[str, ...]) -> list[str]:
    """Names of ``{name}`` placeholders in ``args``, in order of appearance."""
    names: list[str] = []
    for arg in args:
        try:
            fields = [
                f for _, f, _, _ in string.Formatter().parse(arg) if f is not None
            ]
        except ValueError as e:
            raise TargetError(f"bad placeholder in {arg!r}: {e}") from None
        for name in fields:
            if not name.isidentifier():
                raise TargetError(f"bad placeholder {{{name}}} in {arg!r}")
            if name not in names:
                names.append(name)
    return names


class Target:
    """A server process started for a benchmark and stopped afterwards."""

    def __init__(
        self, spec: TargetSpec, *, base_dir: Path = Path(), host: str = "127.0.0.1"
    ) -> None:
        self.spec = spec
        self.host = host
        self.cwd = (base_dir / spec.cwd) if spec.cwd else Path.cwd()
        self.ports: dict[str, int] = {}
        self.command: tuple[str, ...] = spec.command
        self.exit_code: int | None = None
        self._proc: subprocess.Popen[bytes] | None = None
        self._tmp: tempfile.TemporaryDirectory[str] | None = None
        self._log_path: Path | None = None
        self._log_text = ""

    # -- lifecycle -----------------------------------------------------

    def start(self) -> dict[str, int]:
        """Start the server and wait until it is ready; return its ports."""
        spec = self.spec
        if spec.ports == "free":
            for name in placeholders(spec.command):
                kind = socket.SOCK_DGRAM if "udp" in name else socket.SOCK_STREAM
                self.ports[name] = free_port(self.host, kind)
            self.command = tuple(arg.format(**self.ports) for arg in spec.command)
        env = dict(os.environ) if spec.inherit_env else {}
        env.update({k: v.format(**self.ports) for k, v in spec.env.items()})
        self._tmp = tempfile.TemporaryDirectory(prefix="shardnet-bench-")
        self._log_path = Path(self._tmp.name) / "target.log"
        executable = (
            shutil.which(self.command[0], path=env.get("PATH")) or self.command[0]
        )
        log.info("starting target: %s", " ".join(self.command))
        with self._log_path.open("wb") as out:
            try:
                self._proc = subprocess.Popen(  # noqa: S603 - the operator's command
                    [executable, *self.command[1:]],
                    stdin=subprocess.DEVNULL,
                    stdout=out,
                    stderr=subprocess.STDOUT,
                    cwd=self.cwd,
                    env=env,
                    start_new_session=True,
                )
            except OSError as e:
                self._cleanup()
                raise TargetError(f"cannot start {self.command[0]!r}: {e}") from None
        try:
            self._wait_ready()
        except BaseException:
            self.kill()
            raise
        log.info("target ready: %s", self.describe_ports())
        return dict(self.ports)

    @property
    def running(self) -> bool:
        return self._proc is not None and self._proc.poll() is None

    def stop(self) -> int:
        """Signal the server and require a clean exit; return its status."""
        proc = self._proc
        if proc is None:
            raise TargetError("target was not started")
        spec = self.spec
        try:
            if proc.poll() is not None:
                self.exit_code = proc.returncode
                raise TargetError(
                    f"target exited early with status {proc.returncode}\n"
                    + self.log_tail()
                )
            proc.send_signal(getattr(signal, spec.stop_signal))
            try:
                self.exit_code = proc.wait(timeout=spec.stop_timeout)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                self.exit_code = proc.returncode
                raise TargetError(
                    f"target did not stop within {spec.stop_timeout:g}s of "
                    f"{spec.stop_signal}; killed\n" + self.log_tail()
                ) from None
            if self.exit_code != spec.expect_exit:
                raise TargetError(
                    f"target exited with status {self.exit_code}, expected "
                    f"{spec.expect_exit}\n" + self.log_tail()
                )
            if spec.stop_pattern and not re.search(
                spec.stop_pattern, self.read_log(), re.MULTILINE
            ):
                raise TargetError(
                    f"target output lacks {spec.stop_pattern!r} after stopping\n"
                    + self.log_tail()
                )
            return self.exit_code
        finally:
            self._cleanup()

    def kill(self) -> None:
        """Stop the server at once, without checks (error paths)."""
        proc = self._proc
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait()
            self.exit_code = proc.returncode
        self._cleanup()

    def __enter__(self) -> Target:
        self.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if exc_type is None:
            self.stop()
        else:
            self.kill()

    # -- output --------------------------------------------------------

    def read_log(self) -> str:
        """The server's output so far (kept after the log file is gone)."""
        if self._log_path is not None and self._log_path.exists():
            with self._log_path.open("rb") as f:
                self._log_text = f.read(_MAX_LOG_SCAN).decode(errors="replace")
        return self._log_text

    def log_tail(self, lines: int = 20) -> str:
        tail = self.read_log().splitlines()[-lines:]
        return "\n".join(f"  | {line}" for line in tail) if tail else "  (no output)"

    def describe_ports(self) -> str:
        return " ".join(f"{k}={v}" for k, v in self.ports.items()) or "(none)"

    # -- internals -----------------------------------------------------

    def _wait_ready(self) -> None:
        spec = self.spec
        proc = self._proc
        if proc is None:
            raise TargetError("target was not started")
        pattern = (
            re.compile(spec.ready_pattern, re.MULTILINE) if spec.ready_pattern else None
        )
        deadline = time.monotonic() + spec.ready_timeout
        while True:
            if pattern is not None:
                m = pattern.search(self.read_log())
                if m is not None:
                    line_end = self._log_text.find("\n", m.start())
                    line = self._log_text[
                        m.start() : line_end if line_end >= 0 else None
                    ]
                    self._ports_from(line)
                    return
            elif self._tcp_ports_accept():
                return
            if proc.poll() is not None:
                raise TargetError(
                    f"target exited with status {proc.returncode} before it "
                    "was ready\n" + self.log_tail()
                )
            if time.monotonic() >= deadline:
                raise TargetError(
                    f"target not ready within {spec.ready_timeout:g}s\n"
                    + self.log_tail()
                )
            time.sleep(_POLL)

    def _ports_from(self, line: str) -> None:
        if self.spec.ports != "listening":
            return
        found = {k: int(v) for k, v in _PORT_PAIR.findall(line)}
        found = {k: v for k, v in found.items() if 0 < v < 65536}
        if not found:
            raise TargetError(f"ready line has no name=port pairs: {line!r}")
        self.ports = found

    def _tcp_ports_accept(self) -> bool:
        for name, port in self.ports.items():
            if "udp" in name:
                continue
            try:
                with socket.create_connection((self.host, port), timeout=0.2):
                    pass
            except OSError:
                return False
        return True

    def _cleanup(self) -> None:
        self.read_log()
        if self._tmp is not None:
            self._tmp.cleanup()
            self._tmp = None
        self._log_path = None
