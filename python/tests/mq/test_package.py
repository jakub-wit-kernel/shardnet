# SPDX-License-Identifier: Apache-2.0
"""The public names of the package and the layering of its modules."""

from __future__ import annotations

import ast
from pathlib import Path

import shardnet.mq
from shardnet.mq import Broker, BrokerConfig, Consumer, Producer

LAYERS = [
    {"errors", "clock", "wire", "codec", "config", "schema", "messages"},
    {"records", "index", "segment", "log"},
    {"topics", "offsets", "coordinator"},
    {"handlers", "broker"},
    {"client", "producer", "consumer", "admin", "assignors", "partitioner"},
    {"cli"},
]
PACKAGE = Path(shardnet.mq.__file__).parent


def layer_of(module: str) -> int:
    return next(i for i, names in enumerate(LAYERS) if module in names)


def runtime_imports(path: Path) -> set[str]:
    """Sibling modules imported outside ``if TYPE_CHECKING:`` blocks."""
    found: set[str] = set()
    for node in ast.parse(path.read_text()).body:
        if not isinstance(node, ast.ImportFrom) or node.level != 1:
            continue
        if node.module is None:
            found.update(alias.name for alias in node.names)
        else:
            found.add(node.module)
    return found


def test_exports_resolve() -> None:
    for name in shardnet.mq.__all__:
        assert getattr(shardnet.mq, name) is not None
    assert {Broker, BrokerConfig, Consumer, Producer} <= {
        getattr(shardnet.mq, n) for n in shardnet.mq.__all__
    }


def test_every_module_has_a_layer() -> None:
    modules = {p.stem for p in PACKAGE.glob("*.py")} - {"__init__"}
    assert modules == set().union(*LAYERS)


def test_modules_only_import_lower_layers() -> None:
    for path in PACKAGE.glob("*.py"):
        if path.stem == "__init__":
            continue
        for imported in runtime_imports(path):
            assert layer_of(imported) <= layer_of(path.stem), (path.stem, imported)
