# SPDX-License-Identifier: Apache-2.0
"""The package's top-level exports and module hygiene."""

from __future__ import annotations

import importlib
import pkgutil
from pathlib import Path

import shardnet.http


def test_exports_resolve_and_compose() -> None:
    for name in shardnet.http.__all__:
        assert getattr(shardnet.http, name) is not None, name
    router = shardnet.http.Router()
    app = shardnet.http.chain(router, shardnet.http.request_id())
    server = shardnet.http.HttpServer(app, "127.0.0.1", 0)
    assert server.handler is app


def test_every_module_has_license_header_and_docstring() -> None:
    package = Path(shardnet.http.__file__).parent
    for info in pkgutil.iter_modules([str(package)]):
        source = (package / f"{info.name}.py").read_text()
        assert source.startswith("# SPDX-License-Identifier: Apache-2.0\n"), info.name
        module = importlib.import_module(f"shardnet.http.{info.name}")
        assert module.__doc__, info.name


def test_stdlib_http_is_not_shadowed() -> None:
    from http import HTTPStatus

    assert HTTPStatus(404).phrase == "Not Found"
    package = Path(shardnet.http.__file__).parent
    names = {info.name for info in pkgutil.iter_modules([str(package)])}
    assert not names & {"client", "server", "cookies", "cookiejar"}
