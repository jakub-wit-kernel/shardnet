# SPDX-License-Identifier: Apache-2.0
"""Parsing and formatting of human-friendly sizes and durations.

Config files and command lines accept ``"64KiB"``, ``"1.5MB"``, ``"250ms"``
or ``"2m30s"``; code always works in bytes and seconds.
"""

from __future__ import annotations

import re

__all__ = [
    "format_duration",
    "format_size",
    "parse_duration",
    "parse_size",
]

_SIZE_UNITS = {
    "": 1,
    "b": 1,
    "k": 1000,
    "kb": 1000,
    "m": 1000**2,
    "mb": 1000**2,
    "g": 1000**3,
    "gb": 1000**3,
    "t": 1000**4,
    "tb": 1000**4,
    "ki": 1024,
    "kib": 1024,
    "mi": 1024**2,
    "mib": 1024**2,
    "gi": 1024**3,
    "gib": 1024**3,
    "ti": 1024**4,
    "tib": 1024**4,
}

_DURATION_UNITS = {
    "ns": 1e-9,
    "us": 1e-6,
    "µs": 1e-6,
    "ms": 1e-3,
    "s": 1.0,
    "m": 60.0,
    "h": 3600.0,
    "d": 86400.0,
}

_SIZE_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*([a-zA-Z]*)\s*$")
_DURATION_PART_RE = re.compile(r"(\d+(?:\.\d+)?)(ns|us|µs|ms|s|m|h|d)")


def parse_size(value: str | int) -> int:
    """Bytes in ``value``: an int, or a number with an SI/IEC suffix."""
    if isinstance(value, bool):
        raise ValueError("size must be a number, not a boolean")
    if isinstance(value, int):
        if value < 0:
            raise ValueError("size must be >= 0")
        return value
    m = _SIZE_RE.match(value)
    if not m:
        raise ValueError(f"invalid size: {value!r}")
    number, unit = m.groups()
    mult = _SIZE_UNITS.get(unit.lower())
    if mult is None:
        raise ValueError(f"unknown size unit {unit!r} in {value!r}")
    result = float(number) * mult
    if result != int(result):
        raise ValueError(f"size is not a whole number of bytes: {value!r}")
    return int(result)


def parse_duration(value: str | float) -> float:
    """Seconds in ``value``: a number (seconds) or e.g. ``"1h30m"``, ``"250ms"``."""
    if isinstance(value, bool):
        raise ValueError("duration must be a number, not a boolean")
    if isinstance(value, int | float):
        if value < 0:
            raise ValueError("duration must be >= 0")
        return float(value)
    text = value.strip()
    if not text:
        raise ValueError("empty duration")
    try:
        seconds = float(text)
    except ValueError:
        pass
    else:
        if seconds < 0:
            raise ValueError("duration must be >= 0")
        return seconds
    pos = 0
    total = 0.0
    for m in _DURATION_PART_RE.finditer(text):
        if m.start() != pos:
            break
        total += float(m.group(1)) * _DURATION_UNITS[m.group(2)]
        pos = m.end()
    if pos != len(text):
        raise ValueError(f"invalid duration: {value!r}")
    return total


def format_size(n: int) -> str:
    """Compact IEC rendering: ``1536 -> '1.5KiB'``."""
    if n < 0:
        return "-" + format_size(-n)
    value = float(n)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024 or unit == "TiB":
            if unit == "B":
                return f"{n}B"
            text = f"{value:.1f}".rstrip("0").rstrip(".")
            return f"{text}{unit}"
        value /= 1024
    raise AssertionError("unreachable")  # pragma: no cover


def format_duration(seconds: float) -> str:
    """Compact rendering with a sensible unit: ``0.00025 -> '250us'``."""
    if seconds < 0:
        return "-" + format_duration(-seconds)
    if seconds == 0:
        return "0s"
    for unit, scale in (("ns", 1e-9), ("us", 1e-6), ("ms", 1e-3)):
        if seconds < scale * 1000:
            return f"{seconds / scale:.3g}{unit}"
    if seconds < 60:
        return f"{seconds:.3g}s"
    whole = round(seconds)
    days, rem = divmod(whole, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, secs = divmod(rem, 60)
    parts = [
        f"{v}{u}"
        for v, u in ((days, "d"), (hours, "h"), (minutes, "m"), (secs, "s"))
        if v
    ]
    return "".join(parts)
