# SPDX-License-Identifier: Apache-2.0
"""The gateway's configuration file: dataclasses, loading and validation.

A config is a TOML file read with :func:`shardnet.common.config.build`,
which already rejects unknown keys and wrong types. :func:`validate`
then checks what types cannot express: references between tables
(a route's upstream, a route's rate-limit policy), unique names,
addresses, CIDR lists, host and path patterns. Every problem raises a
:class:`~shardnet.common.errors.ConfigError` naming the offending key,
such as ``routes[2].upstream: unknown upstream 'billing'``.

Validation builds the same objects the running gateway uses (matchers,
CIDR sets, hash keys), so a config that passes ``shardnet gateway
check`` cannot fail later when it is loaded or reloaded.
"""

from __future__ import annotations

import dataclasses
import os
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Literal

from shardnet.common.config import build, duration_field, load_toml, size_field
from shardnet.common.errors import ConfigError
from shardnet.common.netutil import Address, format_address, parse_address

from .balancer import BALANCERS, HashKey
from .cidr import CidrSet
from .routing import Match

__all__ = [
    "AccessConfig",
    "AdminConfig",
    "BreakerConfig",
    "EndpointConfig",
    "GatewayConfig",
    "HealthCheckConfig",
    "ListenerConfig",
    "OutlierConfig",
    "RateLimitConfig",
    "RetryBudgetConfig",
    "RouteConfig",
    "UpstreamConfig",
    "load_config",
    "parse_config",
    "route_match",
    "validate",
    "with_admin_port",
]

_TOKEN = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")
_NAME = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.\-]{0,63}")


@dataclass(frozen=True)
class ListenerConfig:
    """A socket the gateway accepts client connections on."""

    address: str = "127.0.0.1:8080"
    idle_timeout: float = duration_field(30.0)
    header_timeout: float = duration_field(10.0)
    body_timeout: float = duration_field(30.0)
    write_timeout: float = duration_field(30.0)
    max_header_bytes: int = size_field(64 * 1024)
    max_requests: int = 1000
    """Requests per client connection before it is closed (0: no limit)."""


@dataclass(frozen=True)
class AdminConfig:
    """The admin API's socket."""

    address: str = "127.0.0.1:9901"
    enabled: bool = True


@dataclass(frozen=True)
class AccessConfig:
    """CIDR allow and deny lists (deny wins; an empty allow list allows all)."""

    allow: list[str] = field(default_factory=list)
    deny: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class RateLimitConfig:
    """A named rate-limit policy that routes refer to."""

    name: str
    algorithm: Literal["token_bucket", "sliding_window"] = "token_bucket"
    limit: int = 100
    """Requests per ``period``."""
    period: float = duration_field(1.0)
    burst: int | None = None
    """Token-bucket capacity; defaults to ``limit``."""
    key: str = "ip"
    """``ip``, ``route`` or ``header:<name>``."""
    max_keys: int = 10_000


@dataclass(frozen=True)
class EndpointConfig:
    address: str
    weight: int = 1


@dataclass(frozen=True)
class HealthCheckConfig:
    """Active HTTP health checks for every endpoint of an upstream."""

    path: str = "/healthz"
    interval: float = duration_field(5.0)
    timeout: float = duration_field(2.0)
    expected_status: list[int] = field(default_factory=lambda: [200])
    rise: int = 2
    """Consecutive passes that bring an unhealthy endpoint back."""
    fall: int = 3
    """Consecutive failures that take a healthy endpoint out."""
    host: str | None = None
    """Host header for the checks; the endpoint address by default."""


@dataclass(frozen=True)
class OutlierConfig:
    """Passive ejection of endpoints that fail real requests."""

    consecutive_5xx: int = 5
    consecutive_connect_failures: int = 3
    base_ejection: float = duration_field(10.0)
    max_ejection: float = duration_field(300.0)
    max_ejected_percent: int = 50


@dataclass(frozen=True)
class BreakerConfig:
    """A circuit breaker in front of a whole upstream."""

    failure_threshold: int = 5
    open_timeout: float = duration_field(10.0)
    half_open_requests: int = 1
    success_threshold: int = 1


@dataclass(frozen=True)
class RetryBudgetConfig:
    ratio: float = 0.2
    min_retries: int = 3
    """Retries per window allowed whatever the ratio says."""
    window: float = duration_field(10.0)


@dataclass(frozen=True)
class UpstreamConfig:
    """A pool of endpoints and how traffic is spread and guarded."""

    name: str
    endpoints: list[EndpointConfig] = field(default_factory=list)
    balancer: str = "round_robin"
    hash_key: str = "ip"
    """For consistent_hash: ``ip``, ``header:<name>`` or ``cookie:<name>``."""
    virtual_nodes: int = 160
    slow_start: float = duration_field(0.0)
    max_idle: int = 16
    """Idle keep-alive connections kept per endpoint."""
    idle_timeout: float = duration_field(60.0)
    health_check: HealthCheckConfig | None = None
    outlier: OutlierConfig = field(default_factory=OutlierConfig)
    circuit_breaker: BreakerConfig | None = None
    retry_budget: RetryBudgetConfig = field(default_factory=RetryBudgetConfig)


@dataclass(frozen=True)
class RouteConfig:
    """Which requests a route takes and how it forwards them."""

    name: str
    upstream: str
    hosts: list[str] = field(default_factory=list)
    path_prefix: str | None = None
    path: str | None = None
    methods: list[str] = field(default_factory=list)
    """Only requests with these methods match the route."""
    headers: dict[str, str] = field(default_factory=dict)
    allowed_methods: list[str] = field(default_factory=list)
    """Methods the route serves; others match but get 405."""
    strip_prefix: bool = False
    rewrite_prefix: str | None = None
    host_header: Literal["preserve", "endpoint", "rewrite"] = "preserve"
    host_rewrite: str | None = None
    max_body: int = size_field(10 * 1024 * 1024)
    """Largest request body in bytes (0: unlimited)."""
    connect_timeout: float = duration_field(5.0)
    response_timeout: float = duration_field(30.0)
    """Time to the upstream's response head."""
    read_timeout: float = duration_field(60.0)
    """Longest pause between pieces of the upstream's response body."""
    tunnel_idle_timeout: float = duration_field(300.0)
    """Longest silence on an upgraded (WebSocket) connection."""
    retries: int = 1
    retry_statuses: list[int] = field(default_factory=lambda: [502, 503, 504])
    retry_backoff: float = duration_field(0.025)
    retry_backoff_max: float = duration_field(0.25)
    rate_limit: str | None = None
    allow: list[str] = field(default_factory=list)
    deny: list[str] = field(default_factory=list)
    max_concurrent: int = 0
    """Requests in flight on this route (0: unlimited)."""
    queue: int = 0
    queue_timeout: float = duration_field(1.0)


@dataclass(frozen=True)
class GatewayConfig:
    """The whole gateway: listeners, admin API, policies, upstreams, routes."""

    listeners: list[ListenerConfig] = field(default_factory=lambda: [ListenerConfig()])
    admin: AdminConfig = field(default_factory=AdminConfig)
    trusted_proxies: list[str] = field(default_factory=list)
    via: str = "shardnet-gateway"
    """Pseudonym in the Via header."""
    drain: float = duration_field(10.0)
    """Graceful shutdown budget."""
    access_log: bool = False
    """Log one line per request to the ``shardnet.gateway.access`` logger."""
    access: AccessConfig = field(default_factory=AccessConfig)
    rate_limits: list[RateLimitConfig] = field(default_factory=list)
    upstreams: list[UpstreamConfig] = field(default_factory=list)
    routes: list[RouteConfig] = field(default_factory=list)


def route_match(route: RouteConfig) -> Match:
    """The matcher for a route; raises ``ValueError`` if malformed."""
    return Match.build(
        hosts=route.hosts,
        path_prefix=route.path_prefix,
        path=route.path,
        methods=route.methods,
        headers=route.headers,
    )


def _check(condition: bool, key: str, message: str) -> None:
    if not condition:
        raise ConfigError(key, message)


def _address(text: str, key: str) -> Address:
    try:
        address = parse_address(text)
    except ValueError as e:
        raise ConfigError(key, str(e)) from None
    _check(0 <= address.port <= 65535, key, f"invalid port {address.port}")
    return address


def _cidrs(entries: Sequence[str], key: str) -> CidrSet:
    try:
        return CidrSet(entries)
    except ValueError as e:
        raise ConfigError(key, str(e)) from None


def _unique(names: Sequence[str], key: str) -> None:
    seen: set[str] = set()
    for i, name in enumerate(names):
        _check(
            bool(_NAME.fullmatch(name)), f"{key}[{i}].name", f"invalid name {name!r}"
        )
        _check(name not in seen, f"{key}[{i}].name", f"duplicate name {name!r}")
        seen.add(name)


def _methods(methods: Sequence[str], key: str) -> None:
    for i, method in enumerate(methods):
        _check(
            bool(_TOKEN.fullmatch(method)), f"{key}[{i}]", f"invalid method {method!r}"
        )


def _statuses(codes: Sequence[int], key: str) -> None:
    for i, code in enumerate(codes):
        _check(100 <= code <= 599, f"{key}[{i}]", f"invalid status {code}")


def _positive(value: float, key: str) -> None:
    _check(value > 0, key, "must be greater than 0")


def _validate_rate_limit(policy: RateLimitConfig, key: str) -> None:
    _check(policy.limit >= 1, f"{key}.limit", "must be at least 1")
    _positive(policy.period, f"{key}.period")
    _check(
        policy.burst is None or policy.burst >= 1, f"{key}.burst", "must be at least 1"
    )
    _check(policy.max_keys >= 1, f"{key}.max_keys", "must be at least 1")
    kind, _, name = policy.key.partition(":")
    valid = (kind in ("ip", "route") and not name) or (kind == "header" and name)
    _check(bool(valid), f"{key}.key", "use ip, route or header:<name>")


def _validate_upstream(up: UpstreamConfig, key: str) -> None:
    _check(bool(up.endpoints), f"{key}.endpoints", "an upstream needs endpoints")
    seen: set[Address] = set()
    for i, ep in enumerate(up.endpoints):
        where = f"{key}.endpoints[{i}]"
        address = _address(ep.address, f"{where}.address")
        _check(address.port > 0, f"{where}.address", "an endpoint needs a port")
        _check(address not in seen, f"{where}.address", "duplicate endpoint")
        seen.add(address)
        _check(1 <= ep.weight <= 1000, f"{where}.weight", "must be between 1 and 1000")
    _check(
        up.balancer in BALANCERS,
        f"{key}.balancer",
        f"unknown balancer (choose from {', '.join(BALANCERS)})",
    )
    try:
        HashKey.parse(up.hash_key)
    except ValueError as e:
        raise ConfigError(f"{key}.hash_key", str(e)) from None
    _check(1 <= up.virtual_nodes <= 10_000, f"{key}.virtual_nodes", "must be 1-10000")
    _check(up.slow_start >= 0, f"{key}.slow_start", "must not be negative")
    _check(up.max_idle >= 0, f"{key}.max_idle", "must not be negative")
    _positive(up.idle_timeout, f"{key}.idle_timeout")
    if up.health_check is not None:
        hc, where = up.health_check, f"{key}.health_check"
        _check(hc.path.startswith("/"), f"{where}.path", "must start with '/'")
        _positive(hc.interval, f"{where}.interval")
        _positive(hc.timeout, f"{where}.timeout")
        _check(hc.rise >= 1, f"{where}.rise", "must be at least 1")
        _check(hc.fall >= 1, f"{where}.fall", "must be at least 1")
        _check(
            bool(hc.expected_status), f"{where}.expected_status", "must not be empty"
        )
        _statuses(hc.expected_status, f"{where}.expected_status")
    od, where = up.outlier, f"{key}.outlier"
    _check(od.consecutive_5xx >= 0, f"{where}.consecutive_5xx", "must not be negative")
    _check(
        od.consecutive_connect_failures >= 0,
        f"{where}.consecutive_connect_failures",
        "must not be negative",
    )
    _positive(od.base_ejection, f"{where}.base_ejection")
    _check(
        od.max_ejection >= od.base_ejection,
        f"{where}.max_ejection",
        "must not be less than base_ejection",
    )
    _check(
        0 <= od.max_ejected_percent <= 100,
        f"{where}.max_ejected_percent",
        "must be 0-100",
    )
    if up.circuit_breaker is not None:
        cb, where = up.circuit_breaker, f"{key}.circuit_breaker"
        for name in ("failure_threshold", "half_open_requests", "success_threshold"):
            _check(getattr(cb, name) >= 1, f"{where}.{name}", "must be at least 1")
        _positive(cb.open_timeout, f"{where}.open_timeout")
    rb, where = up.retry_budget, f"{key}.retry_budget"
    _check(0 <= rb.ratio <= 10, f"{where}.ratio", "must be between 0 and 10")
    _check(rb.min_retries >= 0, f"{where}.min_retries", "must not be negative")
    _positive(rb.window, f"{where}.window")


def _validate_route(
    route: RouteConfig, key: str, upstreams: set[str], policies: set[str]
) -> None:
    _check(
        route.upstream in upstreams,
        f"{key}.upstream",
        f"unknown upstream {route.upstream!r}",
    )
    try:
        route_match(route)
    except ValueError as e:
        raise ConfigError(key, str(e)) from None
    _methods(route.methods, f"{key}.methods")
    _methods(route.allowed_methods, f"{key}.allowed_methods")
    has_path = route.path_prefix is not None or route.path is not None
    if route.strip_prefix or route.rewrite_prefix is not None:
        _check(has_path, key, "prefix rewriting needs path_prefix or path")
    _check(
        not (route.strip_prefix and route.rewrite_prefix is not None),
        key,
        "set either strip_prefix or rewrite_prefix, not both",
    )
    if route.rewrite_prefix is not None:
        _check(
            route.rewrite_prefix.startswith("/"),
            f"{key}.rewrite_prefix",
            "must start with '/'",
        )
    if route.host_header == "rewrite":
        _check(bool(route.host_rewrite), f"{key}.host_rewrite", "required by 'rewrite'")
    _check(route.max_body >= 0, f"{key}.max_body", "must not be negative")
    for name in (
        "connect_timeout",
        "response_timeout",
        "read_timeout",
        "tunnel_idle_timeout",
        "queue_timeout",
    ):
        _positive(getattr(route, name), f"{key}.{name}")
    _check(0 <= route.retries <= 10, f"{key}.retries", "must be between 0 and 10")
    _statuses(route.retry_statuses, f"{key}.retry_statuses")
    _check(route.retry_backoff >= 0, f"{key}.retry_backoff", "must not be negative")
    _check(
        route.retry_backoff_max >= route.retry_backoff,
        f"{key}.retry_backoff_max",
        "must not be less than retry_backoff",
    )
    if route.rate_limit is not None:
        _check(
            route.rate_limit in policies,
            f"{key}.rate_limit",
            f"unknown rate limit {route.rate_limit!r}",
        )
    _cidrs(route.allow, f"{key}.allow")
    _cidrs(route.deny, f"{key}.deny")
    _check(route.max_concurrent >= 0, f"{key}.max_concurrent", "must not be negative")
    _check(route.queue >= 0, f"{key}.queue", "must not be negative")
    _check(
        route.queue == 0 or route.max_concurrent > 0,
        f"{key}.queue",
        "a queue needs max_concurrent",
    )


def validate(config: GatewayConfig) -> GatewayConfig:
    """Check cross-references and values; return ``config`` or raise."""
    _check(bool(config.listeners), "listeners", "at least one listener is required")
    for i, listener in enumerate(config.listeners):
        key = f"listeners[{i}]"
        _address(listener.address, f"{key}.address")
        for name in ("idle_timeout", "header_timeout", "body_timeout", "write_timeout"):
            _positive(getattr(listener, name), f"{key}.{name}")
        _check(
            listener.max_header_bytes >= 1024, f"{key}.max_header_bytes", "too small"
        )
        _check(
            listener.max_requests >= 0, f"{key}.max_requests", "must not be negative"
        )
    if config.admin.enabled:
        _address(config.admin.address, "admin.address")
    _cidrs(config.trusted_proxies, "trusted_proxies")
    _check(bool(_TOKEN.fullmatch(config.via)), "via", "must be a single token")
    _check(config.drain >= 0, "drain", "must not be negative")
    _cidrs(config.access.allow, "access.allow")
    _cidrs(config.access.deny, "access.deny")
    _unique([p.name for p in config.rate_limits], "rate_limits")
    for i, policy in enumerate(config.rate_limits):
        _validate_rate_limit(policy, f"rate_limits[{i}]")
    _unique([u.name for u in config.upstreams], "upstreams")
    for i, upstream in enumerate(config.upstreams):
        _validate_upstream(upstream, f"upstreams[{i}]")
    _unique([r.name for r in config.routes], "routes")
    upstreams = {u.name for u in config.upstreams}
    policies = {p.name for p in config.rate_limits}
    for i, route in enumerate(config.routes):
        _validate_route(route, f"routes[{i}]", upstreams, policies)
    return config


def parse_config(data: dict[str, object]) -> GatewayConfig:
    """Build and validate a config from parsed TOML."""
    return validate(build(GatewayConfig, data))


def load_config(path: str | os.PathLike[str]) -> GatewayConfig:
    """Read, build and validate a TOML config file."""
    return parse_config(load_toml(path))


def with_admin_port(config: GatewayConfig, port: int) -> GatewayConfig:
    """``config`` with the admin API moved to ``port`` (same host)."""
    host = _address(config.admin.address, "admin.address").host
    address = format_address(host, port)
    admin = dataclasses.replace(config.admin, address=address, enabled=True)
    return dataclasses.replace(config, admin=admin)
