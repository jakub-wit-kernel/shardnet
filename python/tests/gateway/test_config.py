# SPDX-License-Identifier: Apache-2.0
"""Loading gateway config files and the errors validation reports."""

from __future__ import annotations

import copy
import tomllib
from pathlib import Path
from typing import Any

import pytest

from shardnet.common.errors import ConfigError
from shardnet.gateway.config import (
    GatewayConfig,
    load_config,
    parse_config,
    with_admin_port,
)

EXAMPLE = """
trusted_proxies = ["10.0.0.0/8"]
drain = "5s"

[[listeners]]
address = "127.0.0.1:0"
idle_timeout = "15s"

[admin]
address = "127.0.0.1:0"

[access]
deny = ["192.0.2.0/24"]

[[rate_limits]]
name = "per-ip"
algorithm = "sliding_window"
limit = 50
period = "1m"
key = "ip"

[[upstreams]]
name = "api"
balancer = "consistent_hash"
hash_key = "cookie:session"
slow_start = "30s"
endpoints = [
  { address = "127.0.0.1:9001", weight = 2 },
  { address = "[::1]:9002" },
]

[upstreams.health_check]
path = "/ready"
interval = "2s"
expected_status = [200, 204]

[upstreams.circuit_breaker]
failure_threshold = 10

[[routes]]
name = "api"
upstream = "api"
hosts = ["api.example.com", "*.api.example.com"]
path_prefix = "/v1"
strip_prefix = true
max_body = "1MiB"
response_timeout = "2s"
rate_limit = "per-ip"
headers = { "X-Canary" = "*" }
max_concurrent = 100
queue = 10
"""


def parse(text: str) -> GatewayConfig:
    return parse_config(tomllib.loads(text))


def test_example_config_loads(tmp_path: Path) -> None:
    path = tmp_path / "gateway.toml"
    path.write_text(EXAMPLE)
    config = load_config(path)
    assert config.drain == 5.0
    assert config.listeners[0].idle_timeout == 15.0
    (upstream,) = config.upstreams
    assert upstream.endpoints[0].weight == 2
    assert upstream.slow_start == 30.0
    assert upstream.health_check is not None
    assert upstream.health_check.expected_status == [200, 204]
    assert upstream.circuit_breaker is not None
    assert upstream.circuit_breaker.failure_threshold == 10
    (route,) = config.routes
    assert route.max_body == 1 << 20
    assert route.response_timeout == 2.0
    assert config.rate_limits[0].period == 60.0


def test_defaults_give_a_listener_and_admin() -> None:
    config = parse("")
    assert config.listeners[0].address == "127.0.0.1:8080"
    assert config.admin.enabled
    assert config.routes == []


def test_missing_file_is_a_config_error(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="not found"):
        load_config(tmp_path / "nope.toml")


def test_admin_port_override() -> None:
    config = with_admin_port(parse('[admin]\naddress = "[::1]:1"\nenabled = false'), 9)
    assert config.admin.address == "[::1]:9"
    assert config.admin.enabled


BASE: dict[str, Any] = {
    "upstreams": [{"name": "u", "endpoints": [{"address": "127.0.0.1:1"}]}],
    "routes": [{"name": "r", "upstream": "u"}],
}


def with_changes(path: str, value: Any) -> dict[str, Any]:
    """A copy of BASE with the dotted ``path`` set to ``value``."""
    data = copy.deepcopy(BASE)
    node: Any = data
    parts = path.split(".")
    for part in parts[:-1]:
        node = node[int(part)] if part.isdigit() else node.setdefault(part, {})
    last = parts[-1]
    if last.isdigit() and int(last) == len(node):
        node.append(value)
    elif last.isdigit():
        node[int(last)] = value
    else:
        node[last] = value
    return data


@pytest.mark.parametrize(
    ("path", "value", "key", "message"),
    [
        ("routes.0.upstream", "nope", "routes[0].upstream", "unknown upstream"),
        ("routes.0.rate_limit", "x", "routes[0].rate_limit", "unknown rate limit"),
        ("routes.0.hosts", ["bad host"], "routes[0]", "invalid host pattern"),
        ("routes.0.path_prefix", "api", "routes[0]", "must start"),
        ("routes.0.path", "/a/../b", "routes[0]", "not normalised"),
        ("routes.0.strip_prefix", True, "routes[0]", "needs path_prefix"),
        ("routes.0.host_header", "rewrite", "routes[0].host_rewrite", "required"),
        ("routes.0.retries", 11, "routes[0].retries", "between 0 and 10"),
        ("routes.0.retry_statuses", [99], "routes[0].retry_statuses[0]", "invalid"),
        ("routes.0.response_timeout", 0, "routes[0].response_timeout", "greater"),
        ("routes.0.allow", ["10.0.0.1/8"], "routes[0].allow", "invalid network"),
        ("routes.0.methods", ["GE T"], "routes[0].methods[0]", "invalid method"),
        ("routes.0.queue", 5, "routes[0].queue", "needs max_concurrent"),
        ("routes.0.max_body", -1, "routes[0].max_body", ">= 0"),
        ("upstreams.0.endpoints", [], "upstreams[0].endpoints", "needs endpoints"),
        (
            "upstreams.0.balancer",
            "fastest",
            "upstreams[0].balancer",
            "unknown balancer",
        ),
        ("upstreams.0.hash_key", "path", "upstreams[0].hash_key", "invalid hash key"),
        (
            "upstreams.0.endpoints.0.address",
            "h",
            "upstreams[0].endpoints[0].address",
            "port",
        ),
        (
            "upstreams.0.endpoints.0.weight",
            0,
            "upstreams[0].endpoints[0].weight",
            "between",
        ),
        (
            "upstreams.0.health_check",
            {"rise": 0},
            "upstreams[0].health_check.rise",
            "at least",
        ),
        (
            "upstreams.0.health_check",
            {"path": "x"},
            "upstreams[0].health_check.path",
            "start",
        ),
        (
            "upstreams.0.outlier",
            {"base_ejection": "1m", "max_ejection": "10s"},
            "upstreams[0].outlier.max_ejection",
            "less than",
        ),
        (
            "upstreams.0.circuit_breaker",
            {"failure_threshold": 0},
            "upstreams[0].circuit_breaker.failure_threshold",
            "at least",
        ),
        (
            "upstreams.0.retry_budget",
            {"ratio": -1},
            "upstreams[0].retry_budget.ratio",
            "between",
        ),
        ("trusted_proxies", ["nope"], "trusted_proxies", "invalid network"),
        ("access", {"deny": ["::/129"]}, "access.deny", "invalid network"),
        ("listeners", [], "listeners", "at least one"),
        ("listeners", [{"address": "x:99999"}], "listeners[0].address", "port"),
        ("via", "two words", "via", "single token"),
        ("rate_limits", [{"name": "a", "key": "path"}], "rate_limits[0].key", "use ip"),
        (
            "rate_limits",
            [{"name": "a", "limit": 0}],
            "rate_limits[0].limit",
            "at least",
        ),
    ],
)
def test_validation_errors_name_the_key(
    path: str, value: Any, key: str, message: str
) -> None:
    with pytest.raises(ConfigError, match=message) as info:
        parse_config(with_changes(path, value))
    assert info.value.key == key


def test_duplicate_names_are_rejected() -> None:
    data = with_changes("routes.1", {"name": "r", "upstream": "u"})
    with pytest.raises(ConfigError, match="duplicate name") as info:
        parse_config(data)
    assert info.value.key == "routes[1].name"


def test_duplicate_endpoints_are_rejected() -> None:
    data = with_changes("upstreams.0.endpoints.1", {"address": "127.0.0.1:1"})
    with pytest.raises(ConfigError, match="duplicate endpoint"):
        parse_config(data)


def test_unknown_keys_and_bad_types_come_from_build() -> None:
    with pytest.raises(ConfigError, match="unknown setting") as info:
        parse_config(with_changes("routes.0.timeout", 5))
    assert info.value.key == "routes[0].timeout"
    with pytest.raises(ConfigError, match="expected one of"):
        parse_config(with_changes("routes.0.host_header", "keep"))
    with pytest.raises(ConfigError):
        parse_config(with_changes("routes.0.max_body", "lots"))


def test_strip_and_rewrite_are_exclusive() -> None:
    data = with_changes("routes.0.path_prefix", "/a")
    data["routes"][0].update(strip_prefix=True, rewrite_prefix="/b")
    with pytest.raises(ConfigError, match="either strip_prefix"):
        parse_config(data)
