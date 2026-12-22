# SPDX-License-Identifier: Apache-2.0
"""HTTP/1.1 and WebSocket server framework and client on asyncio.

Everything here is written from scratch on the standard library; the
stdlib ``http.server`` and ``http.client`` modules are not used. Inside
this package the standard library's ``http`` module is imported with
absolute imports only (``from http import HTTPStatus``).
"""
