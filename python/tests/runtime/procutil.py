# SPDX-License-Identifier: Apache-2.0
"""Running a server in a child process and talking to it from a test.

Multi-process tests start the server as a separate Python process, so
the fork happens there and never inside the pytest process.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import sys
import time
from collections.abc import Sequence


class ServerProcess:
    """A child process whose stdout lines and stderr text are collected."""

    def __init__(self, proc: asyncio.subprocess.Process) -> None:
        self.proc = proc
        self.lines: asyncio.Queue[str] = asyncio.Queue()
        self.stderr = ""
        assert proc.stdout is not None
        assert proc.stderr is not None
        self._out = asyncio.create_task(self._pump_stdout(proc.stdout))
        self._err = asyncio.create_task(self._pump_stderr(proc.stderr))

    @classmethod
    async def start(
        cls, args: Sequence[str], env: dict[str, str] | None = None
    ) -> ServerProcess:
        full_env = dict(os.environ)
        full_env.update(env or {})
        full_env.setdefault("PYTHONUNBUFFERED", "1")
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            *args,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=full_env,
        )
        return cls(proc)

    async def _pump_stdout(self, stream: asyncio.StreamReader) -> None:
        async for raw in stream:
            await self.lines.put(raw.decode().rstrip("\n"))

    async def _pump_stderr(self, stream: asyncio.StreamReader) -> None:
        async for raw in stream:
            self.stderr += raw.decode()

    async def next_line(self, within: float = 10.0) -> str:
        try:
            return await asyncio.wait_for(self.lines.get(), within)
        except TimeoutError:
            raise AssertionError(
                f"no output within {within} s; stderr:\n{self.stderr}"
            ) from None

    async def wait_stderr(self, text: str, within: float = 10.0) -> None:
        deadline = time.monotonic() + within
        while text not in self.stderr:
            if time.monotonic() > deadline or self._err.done():
                raise AssertionError(f"{text!r} never logged; stderr:\n{self.stderr}")
            await asyncio.sleep(0.01)

    def signal(self, sig: signal.Signals) -> None:
        self.proc.send_signal(sig)

    async def wait(self, within: float = 10.0) -> int:
        try:
            code = await asyncio.wait_for(self.proc.wait(), within)
        except TimeoutError:
            raise AssertionError(
                f"process did not exit within {within} s; stderr:\n{self.stderr}"
            ) from None
        await asyncio.gather(self._out, self._err)
        return code

    async def close(self) -> None:
        """Kill the process if a test left it running."""
        if self.proc.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                self.proc.kill()
            await self.proc.wait()
        for task in (self._out, self._err):
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


def process_gone(pid: int) -> bool:
    """True once ``pid`` has exited (a zombie counts as exited)."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().split(") ", 1)[1].startswith("Z")
    except (FileNotFoundError, ProcessLookupError):
        return True
