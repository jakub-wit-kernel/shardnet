# SPDX-License-Identifier: Apache-2.0
"""Logging setup shared by every shardnet service.

Text output matches the C engine's logger line for line, so logs from a C
``snserver`` and a Python service interleave cleanly::

    2026-12-22T14:03:06.590Z INFO  [w3] listening on 127.0.0.1:7000

The bracketed tag names the worker. It is per task (a ``ContextVar``),
so asyncio tasks of different workers in one process are tagged
correctly. Set it with :func:`set_worker_tag`.

JSON output (one object per line) is available for log shippers.
"""

from __future__ import annotations

import contextvars
import json
import logging
import os
import sys
import time
from typing import IO, Any, Literal

__all__ = [
    "JsonFormatter",
    "TextFormatter",
    "configure_logging",
    "get_logger",
    "get_worker_tag",
    "parse_level",
    "set_worker_tag",
]

_worker_tag: contextvars.ContextVar[str] = contextvars.ContextVar(
    "shardnet_worker_tag", default="main"
)

_LEVELS = {
    "error": logging.ERROR,
    "warn": logging.WARNING,
    "warning": logging.WARNING,
    "info": logging.INFO,
    "debug": logging.DEBUG,
}

_NAMES = {
    logging.CRITICAL: "ERROR",
    logging.ERROR: "ERROR",
    logging.WARNING: "WARN",
    logging.INFO: "INFO",
    logging.DEBUG: "DEBUG",
}

ROOT = "shardnet"


def set_worker_tag(tag: str) -> contextvars.Token[str]:
    """Tag log lines from the current task and its children with ``tag``."""
    return _worker_tag.set(tag[:15])


def get_worker_tag() -> str:
    return _worker_tag.get()


def get_logger(name: str) -> logging.Logger:
    """Logger under the ``shardnet`` hierarchy (``kv`` -> ``shardnet.kv``)."""
    if name == ROOT or name.startswith(ROOT + "."):
        return logging.getLogger(name)
    return logging.getLogger(f"{ROOT}.{name}")


def parse_level(level: str | int) -> int:
    if isinstance(level, int):
        return level
    try:
        return _LEVELS[level.strip().lower()]
    except KeyError:
        raise ValueError(
            f"unknown log level {level!r} (use error, warn, info or debug)"
        ) from None


class _TagFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        if not hasattr(record, "worker"):
            record.worker = _worker_tag.get()
        return True


def _utc_stamp(created: float) -> str:
    t = time.gmtime(created)
    ms = int((created - int(created)) * 1000)
    return time.strftime("%Y-%m-%dT%H:%M:%S", t) + f".{ms:03d}Z"


class TextFormatter(logging.Formatter):
    """``<UTC timestamp> <LEVEL> [<worker>] <message>``, like the C logger."""

    def format(self, record: logging.LogRecord) -> str:
        level = _NAMES.get(record.levelno, record.levelname)
        line = (
            f"{_utc_stamp(record.created)} {level:<5} "
            f"[{getattr(record, 'worker', 'main')}] {record.getMessage()}"
        )
        if record.exc_info:
            line += "\n" + self.formatException(record.exc_info)
        return line


class JsonFormatter(logging.Formatter):
    """One JSON object per line. Extra fields passed via ``extra=`` are kept."""

    _STANDARD = frozenset(
        vars(logging.LogRecord("", 0, "", 0, "", None, None)).keys()
        | {"message", "asctime", "worker"}
    )

    def format(self, record: logging.LogRecord) -> str:
        doc: dict[str, Any] = {
            "ts": _utc_stamp(record.created),
            "level": _NAMES.get(record.levelno, record.levelname).lower(),
            "worker": getattr(record, "worker", "main"),
            "logger": record.name,
            "msg": record.getMessage(),
        }
        doc.update(
            (key, value)
            for key, value in vars(record).items()
            if key not in self._STANDARD and not key.startswith("_")
        )
        if record.exc_info:
            doc["exc"] = self.formatException(record.exc_info)
        return json.dumps(doc, default=str, ensure_ascii=False)


def configure_logging(
    level: str | int | None = None,
    fmt: Literal["text", "json"] = "text",
    stream: IO[str] | None = None,
) -> logging.Logger:
    """Install one handler on the ``shardnet`` logger and return it.

    ``level`` defaults to ``$SHARDNET_LOG_LEVEL`` or ``info``. Calling this
    again replaces the handler, so tests can redirect output freely.
    """
    if level is None:
        level = os.environ.get("SHARDNET_LOG_LEVEL", "info")
    logger = logging.getLogger(ROOT)
    for h in list(logger.handlers):
        if getattr(h, "_shardnet", False):
            logger.removeHandler(h)
    handler = logging.StreamHandler(sys.stderr if stream is None else stream)
    handler._shardnet = True  # type: ignore[attr-defined]
    handler.addFilter(_TagFilter())
    handler.setFormatter(JsonFormatter() if fmt == "json" else TextFormatter())
    logger.addHandler(handler)
    logger.setLevel(parse_level(level))
    logger.propagate = False
    return logger
