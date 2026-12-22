# SPDX-License-Identifier: Apache-2.0
"""The admin API, served on its own port.

Operational endpoints live on a separate listener so they are never
reachable through the proxied routes, can be bound to a private
address, and keep answering while the public listeners are saturated:

``GET /status``
    JSON: config generation, listeners, open client connections, the
    route table, and per upstream its balancer, circuit breaker, retry
    budget and every endpoint's health, ejection and pool state.
``GET /metrics``
    Prometheus text exposition of :class:`~.metrics.GatewayMetrics`.
``POST /reload``
    Reload the config file; 200 with the new generation, or 422 with
    the validation error while the old configuration keeps running.
``GET /healthz``
    200 while serving, 503 once draining, for load balancers in front
    of the gateway.

The API is deliberately small and read-mostly: there is no endpoint
that changes routing directly, so the config file stays the single
source of truth.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from shardnet.http.message import Request, Response
from shardnet.http.router import Router
from shardnet.runtime.metrics import CONTENT_TYPE

if TYPE_CHECKING:
    from .service import GatewayService

__all__ = ["admin_router"]


def admin_router(service: GatewayService) -> Router:
    """A router serving the admin endpoints of ``service``."""
    router = Router()

    @router.get("/status")
    async def status(request: Request) -> Response:
        state = service.current()
        body = state.status(service.clock())
        body["listeners"] = service.ports
        body["connections"] = service.connections()
        body["draining"] = service.draining
        return Response.json(body, indent=2)

    @router.get("/metrics")
    async def metrics(request: Request) -> Response:
        return Response(service.metrics.render(), content_type=CONTENT_TYPE)

    @router.post("/reload")
    async def reload(request: Request) -> Response:
        result = await service.reload()
        return Response.json(result.as_dict(), status=200 if result.ok else 422)

    @router.get("/healthz")
    async def healthz(request: Request) -> Response:
        if service.draining:
            return Response.json({"status": "draining"}, status=503)
        generation = service.current().generation
        return Response.json({"status": "ok", "generation": generation})

    return router
