# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
import io
import json
import logging
import re

import pytest

from shardnet.common.log import (
    configure_logging,
    get_logger,
    get_worker_tag,
    parse_level,
    set_worker_tag,
)

LINE = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z (\w+) +\[(\S+)\] (.*)$")


def test_text_format_matches_c_logger(log_stream: io.StringIO) -> None:
    get_logger("kv").info("listening on %s", "127.0.0.1:1")
    get_logger("kv").warning("careful")
    lines = log_stream.getvalue().splitlines()
    m = LINE.match(lines[0])
    assert m
    assert m.groups() == ("INFO", "main", "listening on 127.0.0.1:1")
    m2 = LINE.match(lines[1])
    assert m2
    assert m2.group(1) == "WARN"


async def test_worker_tag_is_per_task(log_stream: io.StringIO) -> None:
    async def work(tag: str) -> None:
        set_worker_tag(tag)
        await asyncio.sleep(0)
        get_logger("x").info("hello from %s", tag)

    await asyncio.gather(work("w0"), work("w1"))
    tags = sorted(
        LINE.match(line).group(2) for line in log_stream.getvalue().splitlines()
    )  # type: ignore[union-attr]
    assert tags == ["w0", "w1"]
    assert get_worker_tag() == "main"


def test_worker_tag_is_truncated() -> None:
    token = set_worker_tag("x" * 40)
    try:
        assert get_worker_tag() == "x" * 15
    finally:
        from shardnet.common.log import _worker_tag

        _worker_tag.reset(token)


def test_json_format_keeps_extras() -> None:
    stream = io.StringIO()
    configure_logging("info", fmt="json", stream=stream)
    get_logger("shardnet.mq").info("msg %d", 1, extra={"topic": "t"})
    try:
        raise RuntimeError("boom")
    except RuntimeError:
        get_logger("mq").exception("failed")
    first, second = (json.loads(line) for line in stream.getvalue().splitlines())
    assert first["msg"] == "msg 1"
    assert first["level"] == "info"
    assert first["topic"] == "t"
    assert first["logger"] == "shardnet.mq"
    assert "RuntimeError: boom" in second["exc"]


def test_level_filtering_and_reconfigure() -> None:
    stream = io.StringIO()
    configure_logging("warn", stream=stream)
    configure_logging("warn", stream=stream)  # replaces, does not duplicate
    get_logger("a").info("hidden")
    get_logger("a").error("shown")
    assert stream.getvalue().count("shown") == 1
    assert "hidden" not in stream.getvalue()
    assert (
        len(
            [
                h
                for h in logging.getLogger("shardnet").handlers
                if getattr(h, "_shardnet", False)
            ]
        )
        == 1
    )


def test_level_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SHARDNET_LOG_LEVEL", "debug")
    logger = configure_logging(stream=io.StringIO())
    assert logger.level == logging.DEBUG


@pytest.mark.parametrize(
    ("name", "level"),
    [
        ("error", logging.ERROR),
        ("WARN", logging.WARNING),
        ("warning", logging.WARNING),
        (" info ", logging.INFO),
        ("debug", logging.DEBUG),
        (5, 5),
    ],
)
def test_parse_level(name: str | int, level: int) -> None:
    assert parse_level(name) == level


def test_parse_level_rejects_unknown() -> None:
    with pytest.raises(ValueError, match="unknown log level"):
        parse_level("loud")


def test_exception_in_text_format(log_stream: io.StringIO) -> None:
    try:
        raise KeyError("k")
    except KeyError:
        get_logger("t").exception("oops")
    assert "Traceback" in log_stream.getvalue()
