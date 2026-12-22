# SPDX-License-Identifier: Apache-2.0
"""Compiling a config into runtime state: routes, upstreams, pools."""

from __future__ import annotations

import tomllib

from shardnet.gateway.balancer import ConsistentHash, SmoothWeighted
from shardnet.gateway.config import parse_config
from shardnet.gateway.paths import normalize
from shardnet.gateway.state import GatewayState
from shardnet.http.headers import Headers

CONFIG = """
trusted_proxies = ["10.0.0.0/8"]
[access]
deny = ["192.0.2.0/24"]

[[rate_limits]]
name = "slow"
limit = 1
key = "header:X-Key"

[[upstreams]]
name = "web"
balancer = "weighted_round_robin"
endpoints = [{ address = "127.0.0.1:9001", weight = 3 }, { address = "127.0.0.1:9002" }]
[upstreams.circuit_breaker]

[[upstreams]]
name = "sticky"
balancer = "consistent_hash"
hash_key = "header:X-User"
endpoints = [{ address = "127.0.0.1:9001" }, { address = "127.0.0.1:9003" }]

[[routes]]
name = "api"
upstream = "sticky"
path_prefix = "/api"
rate_limit = "slow"
deny = ["10.1.0.0/16"]
max_concurrent = 2
queue = 1

[[routes]]
name = "site"
upstream = "web"
"""


def build() -> GatewayState:
    return GatewayState(parse_config(tomllib.loads(CONFIG)), generation=7)


def test_routes_are_compiled_in_order() -> None:
    state = build()
    api = state.routes.match("x", normalize("/api/v1"), "GET", Headers())
    site = state.routes.match("x", normalize("/"), "GET", Headers())
    assert api is not None
    assert site is not None
    assert (api.name, site.name) == ("api", "site")
    assert api.upstream is state.upstreams["sticky"]
    assert api.limiter is state.limiters["slow"]
    assert api.limit_key == "header:X-Key"
    assert "10.1.2.3" in api.deny
    assert api.concurrency is not None
    assert api.concurrency.limit == 2
    assert site.limiter is None
    assert site.concurrency is None


def test_upstreams_get_their_policies() -> None:
    state = build()
    web, sticky = state.upstreams["web"], state.upstreams["sticky"]
    assert isinstance(web.balancer, SmoothWeighted)
    assert web.breaker is not None
    assert web.hash_key is None
    assert isinstance(sticky.balancer, ConsistentHash)
    assert str(sticky.hash_key) == "header:X-User"
    assert sticky.breaker is None


def test_pools_are_shared_per_address() -> None:
    state = build()
    assert sorted(state.pools) == ["127.0.0.1:9001", "127.0.0.1:9002", "127.0.0.1:9003"]
    assert len(list(state.endpoints())) == 4


def test_pick_prefers_untried_available_endpoints() -> None:
    state = build()
    web = state.upstreams["web"]
    a, b = web.endpoints
    assert web.pick(0.0, {a.key}, None) is b
    # Everything tried: any available endpoint may be used again.
    assert web.pick(0.0, {a.key, b.key}, None) in (a, b)
    b.healthy = False
    assert web.pick(0.0, {a.key}, None) is a
    a.ejected_until = 10.0
    assert web.pick(0.0, set(), None) is None


def test_status_lists_routes_and_upstreams() -> None:
    status = build().status(0.0)
    assert status["generation"] == 7
    assert [r["name"] for r in status["routes"]] == ["api", "site"]
    web = status["upstreams"][0]
    assert web["balancer"] == "weighted_round_robin"
    assert web["available"] == 2
    assert web["circuit_breaker"]["state"] == "closed"
    assert status["upstreams"][1]["circuit_breaker"] is None
    connections = web["endpoints"][0]["connections"]
    assert connections == {"idle": 0, "active": 0, "opened": 0, "reused": 0}


def test_ejections_are_reported_with_the_upstream_name() -> None:
    seen: list[tuple[str, str]] = []
    config = parse_config(tomllib.loads(CONFIG))
    state = GatewayState(config, on_eject=lambda up, ep, d: seen.append((up, ep.key)))
    web = state.upstreams["web"]
    ep = web.endpoints[0]
    for _ in range(3):
        web.outlier.connect_failure(ep, 0.0)
    assert seen == [("web", "127.0.0.1:9001")]


def reloaded(old: GatewayState, text: str) -> GatewayState:
    return GatewayState(
        parse_config(tomllib.loads(text)), generation=old.generation + 1, previous=old
    )


def test_unchanged_endpoints_keep_their_state_across_a_reload() -> None:
    old = build()
    web = old.upstreams["web"]
    kept, dropped = web.endpoints
    kept.healthy = False
    kept.ejected_until = 99.0
    kept.inflight = 2
    text = CONFIG.replace(
        '{ address = "127.0.0.1:9001", weight = 3 }, { address = "127.0.0.1:9002" }',
        '{ address = "127.0.0.1:9001", weight = 5 }, { address = "127.0.0.1:9004" }',
    )
    new = reloaded(old, text)
    first, added = new.upstreams["web"].endpoints
    assert first is kept
    assert first.weight == 5
    assert not first.healthy
    assert first.inflight == 2
    assert added is not dropped
    assert added.healthy
    assert new.generation == 8


def test_pools_carry_over_and_dropped_ones_are_retired() -> None:
    old = build()
    text = CONFIG.replace("127.0.0.1:9002", "127.0.0.1:9004")
    new = reloaded(old, text)
    assert new.pools["127.0.0.1:9001"] is old.pools["127.0.0.1:9001"]
    assert old.retire(new) == 1
    assert old.pools["127.0.0.1:9002"].retired
    assert not new.pools["127.0.0.1:9001"].retired


def test_unchanged_policies_are_kept_and_changed_ones_rebuilt() -> None:
    old = build()
    same = reloaded(old, CONFIG)
    assert same.upstreams["web"].breaker is old.upstreams["web"].breaker
    assert same.upstreams["web"].budget is old.upstreams["web"].budget
    assert same.limiters["slow"] is old.limiters["slow"]
    old_api = next(iter(old.routes))
    new_api = next(iter(same.routes))
    assert new_api.concurrency is old_api.concurrency

    changed = reloaded(
        old,
        CONFIG.replace("limit = 1\n", "limit = 2\n")
        .replace(
            "[upstreams.circuit_breaker]",
            '[upstreams.circuit_breaker]\nopen_timeout = "1s"',
        )
        .replace("max_concurrent = 2", "max_concurrent = 3"),
    )
    assert changed.upstreams["web"].breaker is not old.upstreams["web"].breaker
    assert changed.limiters["slow"] is not old.limiters["slow"]
    assert next(iter(changed.routes)).concurrency is not old_api.concurrency


def test_endpoints_moving_between_upstreams_start_fresh() -> None:
    old = build()
    old.upstreams["sticky"].endpoints[1].healthy = False
    text = CONFIG.replace('name = "sticky"', 'name = "renamed"').replace(
        'upstream = "sticky"', 'upstream = "renamed"'
    )
    new = reloaded(old, text)
    assert all(ep.healthy for ep in new.upstreams["renamed"].endpoints)
