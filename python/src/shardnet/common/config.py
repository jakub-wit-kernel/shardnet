# SPDX-License-Identifier: Apache-2.0
"""Typed configuration: dataclasses filled from TOML, the environment and CLIs.

Every service describes its settings as a frozen dataclass. :func:`build`
turns a plain mapping (parsed TOML, say) into that dataclass. It checks
and converts each value against the field's annotation and rejects
unknown keys, so a typo in a config file is an error, not a silently
ignored setting.

Sizes and durations are ordinary ``int`` / ``float`` fields marked with
:func:`size_field` or :func:`duration_field`; those accept ``"64KiB"`` or
``"250ms"`` as well as plain numbers.

Precedence, lowest first: dataclass defaults, the config file,
environment variables (:func:`env_overrides`), command-line flags.
"""

from __future__ import annotations

import dataclasses
import enum
import os
import tomllib
import types
import typing
from collections.abc import Mapping, MutableMapping
from pathlib import Path
from typing import Any, TypeVar, get_args, get_origin, get_type_hints

from .errors import ConfigError
from .units import parse_duration, parse_size

__all__ = [
    "build",
    "duration_field",
    "env_overrides",
    "load_toml",
    "merge",
    "size_field",
    "to_dict",
]

T = TypeVar("T")

_UNIT_KEY = "shardnet.unit"


def size_field(default: int, **kwargs: Any) -> Any:
    """A byte-count field that also accepts strings such as ``"1MiB"``."""
    meta = dict(kwargs.pop("metadata", {}))
    meta[_UNIT_KEY] = "size"
    return dataclasses.field(default=default, metadata=meta, **kwargs)


def duration_field(default: float, **kwargs: Any) -> Any:
    """A seconds field that also accepts strings such as ``"1m30s"``."""
    meta = dict(kwargs.pop("metadata", {}))
    meta[_UNIT_KEY] = "duration"
    return dataclasses.field(default=default, metadata=meta, **kwargs)


def load_toml(path: str | os.PathLike[str]) -> dict[str, Any]:
    """Parse a TOML file, turning syntax errors into :class:`ConfigError`."""
    p = Path(path)
    try:
        with p.open("rb") as f:
            return tomllib.load(f)
    except FileNotFoundError:
        raise ConfigError(str(p), "config file not found") from None
    except tomllib.TOMLDecodeError as e:
        raise ConfigError(str(p), f"invalid TOML: {e}") from None


def merge(base: Mapping[str, Any], override: Mapping[str, Any]) -> dict[str, Any]:
    """Deep-merge two mappings; tables merge, other values in ``override`` win."""
    out: dict[str, Any] = dict(base)
    for key, value in override.items():
        current = out.get(key)
        if isinstance(current, Mapping) and isinstance(value, Mapping):
            out[key] = merge(current, value)
        else:
            out[key] = value
    return out


def env_overrides(
    prefix: str, environ: Mapping[str, str] | None = None
) -> dict[str, Any]:
    """Settings from environment variables named ``<PREFIX>_<KEY>``.

    A double underscore descends into a table, so with prefix ``SHARDNET_KV``
    the variable ``SHARDNET_KV_LIMITS__MAX_CLIENTS=10`` yields
    ``{"limits": {"max_clients": "10"}}``. Values stay strings; :func:`build`
    converts them to the field's type.
    """
    env = os.environ if environ is None else environ
    lead = prefix.rstrip("_").upper() + "_"
    out: dict[str, Any] = {}
    for name, value in env.items():
        if not name.startswith(lead) or len(name) == len(lead):
            continue
        path = [part.lower() for part in name[len(lead) :].split("__")]
        if any(not part for part in path):
            continue
        node: MutableMapping[str, Any] = out
        for part in path[:-1]:
            child = node.setdefault(part, {})
            if not isinstance(child, dict):
                break
            node = child
        else:
            node[path[-1]] = value
    return out


def build(cls: type[T], data: Mapping[str, Any] | None = None, *, path: str = "") -> T:
    """Instantiate dataclass ``cls`` from ``data``, converting and validating."""
    if not dataclasses.is_dataclass(cls):
        raise TypeError(f"{cls!r} is not a dataclass")
    data = {} if data is None else data
    if not isinstance(data, Mapping):
        raise ConfigError(path or cls.__name__, "expected a table")
    hints = get_type_hints(cls)
    fields = {f.name: f for f in dataclasses.fields(cls) if f.init}
    unknown = sorted(set(data) - set(fields))
    if unknown:
        where = _join(path, unknown[0])
        raise ConfigError(
            where, f"unknown setting (valid: {', '.join(sorted(fields))})"
        )
    kwargs: dict[str, Any] = {}
    for name, f in fields.items():
        if name not in data:
            continue
        key = _join(path, name)
        kwargs[name] = _convert(hints[name], data[name], key, f.metadata.get(_UNIT_KEY))
    try:
        return cls(**kwargs)
    except ConfigError:
        raise
    except (TypeError, ValueError) as e:
        raise ConfigError(path or cls.__name__, str(e)) from None


def to_dict(obj: Any) -> Any:
    """Inverse of :func:`build`: plain data suitable for TOML or JSON."""
    if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
        return {f.name: to_dict(getattr(obj, f.name)) for f in dataclasses.fields(obj)}
    if isinstance(obj, enum.Enum):
        return obj.value
    if isinstance(obj, list | tuple):
        return [to_dict(v) for v in obj]
    if isinstance(obj, Mapping):
        return {str(k): to_dict(v) for k, v in obj.items()}
    return obj


def _join(path: str, name: str) -> str:
    return f"{path}.{name}" if path else name


def _convert(tp: Any, value: Any, key: str, unit: str | None) -> Any:
    origin = get_origin(tp)

    if origin is typing.Union or origin is types.UnionType:
        args = get_args(tp)
        if value is None and type(None) in args:
            return None
        if (
            isinstance(value, str)
            and value.lower() in ("", "none", "null")
            and (type(None) in args)
        ):
            return None
        errors = []
        for arg in args:
            if arg is type(None):
                continue
            try:
                return _convert(arg, value, key, unit)
            except ConfigError as e:
                errors.append(e.message)
        raise ConfigError(key, "; ".join(errors) or "invalid value")

    if origin is typing.Literal:
        choices = get_args(tp)
        if value in choices:
            return value
        raise ConfigError(key, f"expected one of {', '.join(map(repr, choices))}")

    if origin in (list, tuple):
        items = _as_list(value, key)
        args = get_args(tp)
        if origin is tuple and args and args[-1] is not Ellipsis:
            if len(items) != len(args):
                raise ConfigError(key, f"expected {len(args)} items")
            return tuple(
                _convert(a, v, f"{key}[{i}]", unit)
                for i, (a, v) in enumerate(zip(args, items, strict=True))
            )
        item_tp = args[0] if args else Any
        converted = [
            _convert(item_tp, v, f"{key}[{i}]", unit) for i, v in enumerate(items)
        ]
        return tuple(converted) if origin is tuple else converted

    if origin is dict:
        if not isinstance(value, Mapping):
            raise ConfigError(key, "expected a table")
        args = get_args(tp)
        val_tp = args[1] if len(args) == 2 else Any
        return {
            str(k): _convert(val_tp, v, _join(key, str(k)), unit)
            for k, v in value.items()
        }

    if tp is Any:
        return value
    if dataclasses.is_dataclass(tp) and isinstance(tp, type):
        if not isinstance(value, Mapping):
            raise ConfigError(key, "expected a table")
        return build(tp, value, path=key)
    if isinstance(tp, type) and issubclass(tp, enum.Enum):
        for member in tp:
            if value == member.value or (
                isinstance(value, str) and value.lower() == member.name.lower()
            ):
                return member
        names = ", ".join(repr(m.value) for m in tp)
        raise ConfigError(key, f"expected one of {names}")
    if tp is bool:
        return _as_bool(value, key)
    if tp is int:
        if unit == "size":
            try:
                return parse_size(value)
            except (TypeError, ValueError) as e:
                raise ConfigError(key, str(e)) from None
        return _as_int(value, key)
    if tp is float:
        if unit == "duration":
            try:
                return parse_duration(value)
            except (TypeError, ValueError) as e:
                raise ConfigError(key, str(e)) from None
        return _as_float(value, key)
    if tp is str:
        if isinstance(value, str):
            return value
        raise ConfigError(key, "expected a string")
    if tp is Path:
        if isinstance(value, str | os.PathLike):
            return Path(value)
        raise ConfigError(key, "expected a path")
    raise ConfigError(key, f"unsupported field type {tp!r}")


def _as_list(value: Any, key: str) -> list[Any]:
    if isinstance(value, str):
        return [v.strip() for v in value.split(",") if v.strip()]
    if isinstance(value, list | tuple):
        return list(value)
    raise ConfigError(key, "expected a list")


def _as_bool(value: Any, key: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        low = value.strip().lower()
        if low in ("1", "true", "yes", "on"):
            return True
        if low in ("0", "false", "no", "off"):
            return False
    raise ConfigError(key, "expected a boolean")


def _as_int(value: Any, key: str) -> int:
    if isinstance(value, bool):
        raise ConfigError(key, "expected an integer, not a boolean")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value.strip(), 0)
        except ValueError:
            pass
    raise ConfigError(key, "expected an integer")


def _as_float(value: Any, key: str) -> float:
    if isinstance(value, bool):
        raise ConfigError(key, "expected a number, not a boolean")
    if isinstance(value, int | float):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            pass
    raise ConfigError(key, "expected a number")
