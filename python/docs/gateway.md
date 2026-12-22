# shardnet.gateway

An HTTP reverse proxy and API gateway built on `shardnet.http`. It
routes requests to pools of upstream endpoints, streams bodies in both
directions, balances load, takes failing endpoints out of rotation,
retries safely, enforces rate, size, access and concurrency limits, and
reloads its configuration without dropping a request.

## Command line

```
shardnet gateway serve --config gateway.toml [--admin-port N]
                       [--log-level info] [--log-format text|json]
shardnet gateway check --config gateway.toml
```

`serve` binds every listener and the admin API, then prints one line to
stdout and flushes it:

```
listening gateway=8080 admin=9901
```

With several listeners the ports are joined with commas
(`gateway=8080,8081`); `admin=-` means the admin API is disabled. A
listener address with port 0 lets the kernel pick, and scripts read
the port from this line. `--admin-port` moves the admin API to that
port on its configured host and turns it on.

Signals:

- **SIGTERM / SIGINT**: stop accepting, close idle keep-alive
  connections, let requests in flight finish for up to `drain`, then
  close every upstream connection and exit with status 0. The admin API
  stays up until the listeners have drained, and `/healthz` answers 503
  meanwhile.
- **SIGHUP**: reload the config file (see [Reloading](#reloading)).

`check` loads and validates a config exactly as `serve` would and
prints the routes in the order they are matched:

```
config ok: 2 route(s), 2 upstream(s)
listeners: 0.0.0.0:8080
admin: 127.0.0.1:9901

#  ROUTE  HOSTS            METHODS   PATH         HEADERS     REWRITE       UPSTREAM
1  users  api.example.com  GET,POST  /v1/users/*  x-tenant=*  strip prefix  api (least_connections, 2 endpoints)
2  site   *                *         /*           -           -             site (round_robin, 1 endpoints)
```

Both commands exit with status 1 and a single line on stderr naming the
offending key when the config is invalid:

```
shardnet gateway: routes[1].upstream: unknown upstream 'billing'
```

## Configuration

The config is one TOML file. Durations accept numbers of seconds or
strings such as `"250ms"`, `"5s"` or `"1m30s"`; sizes accept bytes or
strings such as `"64KiB"` or `"10MiB"`. Unknown keys are errors.

```toml
trusted_proxies = ["10.0.0.0/8"]
drain = "15s"
access_log = true

[[listeners]]
address = "0.0.0.0:8080"

[admin]
address = "127.0.0.1:9901"

[access]
deny = ["192.0.2.0/24"]

[[rate_limits]]
name = "per-client"
limit = 50
period = "1s"
burst = 100
key = "ip"

[[upstreams]]
name = "api"
balancer = "least_connections"
slow_start = "30s"
endpoints = [
  { address = "10.0.1.1:8000" },
  { address = "10.0.1.2:8000", weight = 2 },
]
[upstreams.health_check]
path = "/healthz"
interval = "5s"
[upstreams.circuit_breaker]
failure_threshold = 5
open_timeout = "10s"

[[routes]]
name = "users"
upstream = "api"
hosts = ["api.example.com", "*.api.example.com"]
path_prefix = "/v1/users"
strip_prefix = true
rate_limit = "per-client"
max_concurrent = 200
queue = 100
```

### Top level

| key | default | meaning |
| --- | --- | --- |
| `trusted_proxies` | `[]` | CIDRs whose `X-Forwarded-For` is believed (see [Client address](#client-address)) |
| `via` | `"shardnet-gateway"` | pseudonym in the `Via` header added both ways |
| `drain` | `10s` | graceful shutdown budget |
| `access_log` | `false` | one line per request on the `shardnet.gateway.access` logger |

### `[[listeners]]`

Each listener is an HTTP/1.1 server running the same routes.

| key | default | meaning |
| --- | --- | --- |
| `address` | `"127.0.0.1:8080"` | `host:port`; IPv6 as `[::1]:8080` |
| `idle_timeout` | `30s` | idle keep-alive connections are closed after this |
| `header_timeout` | `10s` | time allowed to send a request head |
| `body_timeout` | `30s` | longest pause while receiving a request body |
| `write_timeout` | `30s` | longest stall while writing to the client |
| `max_header_bytes` | `64KiB` | largest request head |
| `max_requests` | `1000` | requests per client connection (0: no limit) |

### `[admin]`

| key | default | meaning |
| --- | --- | --- |
| `address` | `"127.0.0.1:9901"` | where the admin API listens |
| `enabled` | `true` | serve the admin API at all |

### `[access]`

Global CIDR lists (IPv4 and IPv6), checked against the client address
before routing. `deny` wins over `allow`; an empty `allow` list allows
everyone. A refused client gets 403. Routes have their own `allow` and
`deny` lists, checked after the global ones.

### `[[rate_limits]]`

Named policies that routes refer to with `rate_limit = "<name>"`.

| key | default | meaning |
| --- | --- | --- |
| `name` | required | |
| `algorithm` | `"token_bucket"` | or `"sliding_window"` |
| `limit` | `100` | requests per `period` |
| `period` | `1s` | |
| `burst` | `limit` | token bucket capacity |
| `key` | `"ip"` | `ip` (client address), `route` (one shared limit) or `header:<name>` |
| `max_keys` | `10000` | keys tracked; the least recently used is forgotten first |

A token bucket refills `limit` tokens per `period` up to `burst`. A
sliding window counts requests in the last `period`, weighting the
previous window by how much of it still overlaps. An over-limit request
gets 429 with `Retry-After` in whole seconds. A request without the
header a `header:<name>` policy keys on is limited by its client
address instead. Routes that name the same policy share its buckets,
so `key = "ip"` limits a client across all of them, while
`key = "route"` gives every route one bucket of its own.

### `[[upstreams]]`

| key | default | meaning |
| --- | --- | --- |
| `name` | required | |
| `endpoints` | `[]` | `{ address = "host:port", weight = 1 }` tables |
| `balancer` | `"round_robin"` | see [Load balancing](#load-balancing) |
| `hash_key` | `"ip"` | for `consistent_hash`: `ip`, `header:<name>` or `cookie:<name>` |
| `virtual_nodes` | `160` | ring points per unit of weight for `consistent_hash` |
| `slow_start` | `0s` | ramp-up time for an endpoint that comes back |
| `max_idle` | `16` | idle keep-alive connections kept per endpoint |
| `idle_timeout` | `60s` | idle upstream connections are closed after this |

`[upstreams.health_check]` (active checks, off unless present):

| key | default | meaning |
| --- | --- | --- |
| `path` | `"/healthz"` | probed with `GET` on a fresh connection |
| `interval` | `5s` | |
| `timeout` | `2s` | |
| `expected_status` | `[200]` | statuses that pass |
| `rise` | `2` | consecutive passes that bring an endpoint back |
| `fall` | `3` | consecutive failures that take it out |
| `host` | endpoint address | `Host` header of the probe |

`[upstreams.outlier]` (passive ejection, always on):

| key | default | meaning |
| --- | --- | --- |
| `consecutive_5xx` | `5` | 5xx responses in a row that eject an endpoint (0: off) |
| `consecutive_connect_failures` | `3` | failed connects in a row that eject it (0: off) |
| `base_ejection` | `10s` | first ejection; each further one doubles |
| `max_ejection` | `300s` | cap, and the quiet time after which the count resets |
| `max_ejected_percent` | `50` | most of the upstream ejected at once (at least one endpoint) |

`[upstreams.circuit_breaker]` (off unless present):

| key | default | meaning |
| --- | --- | --- |
| `failure_threshold` | `5` | consecutive failures that open the breaker |
| `open_timeout` | `10s` | time open before trial requests are let through |
| `half_open_requests` | `1` | trial requests in flight at once while half-open |
| `success_threshold` | `1` | successful trials that close it again |

`[upstreams.retry_budget]`:

| key | default | meaning |
| --- | --- | --- |
| `ratio` | `0.2` | retries allowed as a fraction of requests in the window |
| `min_retries` | `3` | retries per window allowed regardless of the ratio |
| `window` | `10s` | |

### `[[routes]]`

Routes are tried in file order and the first match wins.

Matching (all given conditions must hold):

| key | meaning |
| --- | --- |
| `hosts` | exact names, or `*.example.com` for any subdomain (not the apex); IP literals too. Empty: any host |
| `path_prefix` | segment-wise prefix: `/api` matches `/api` and `/api/x`, not `/apix` |
| `path` | exact path (instead of `path_prefix`) |
| `methods` | only these methods match |
| `headers` | `{ name = "value" }` exact values, or `"*"` for presence |

Paths are matched after percent-decoding and resolving `.` and `..`
segments. Requests with an encoded `/`, `\` or NUL in the path, or
invalid UTF-8, are refused with 400 so that the route that matched is
also the path the upstream sees.

Forwarding:

| key | default | meaning |
| --- | --- | --- |
| `upstream` | required | |
| `allowed_methods` | all | methods outside the list get 405 with `Allow` |
| `strip_prefix` | `false` | remove `path_prefix` before forwarding |
| `rewrite_prefix` | none | replace `path_prefix` with this |
| `host_header` | `"preserve"` | `preserve` the client's Host, use the `endpoint` address, or `rewrite` to `host_rewrite` |
| `max_body` | `10MiB` | larger bodies get 413 (0: no limit) |
| `connect_timeout` | `5s` | |
| `response_timeout` | `30s` | time until the upstream's response head |
| `read_timeout` | `60s` | longest pause inside the upstream's response body |
| `tunnel_idle_timeout` | `300s` | longest silence on an upgraded connection |
| `retries` | `1` | extra attempts after the first |
| `retry_statuses` | `[502, 503, 504]` | upstream statuses that count as failures to retry |
| `retry_backoff` | `25ms` | base of the jittered exponential backoff |
| `retry_backoff_max` | `250ms` | its cap |
| `rate_limit` | none | name of a `[[rate_limits]]` policy |
| `allow`, `deny` | `[]` | route CIDR lists |
| `max_concurrent` | `0` | requests in flight on the route (0: unlimited) |
| `queue` | `0` | requests that may wait for a slot; more are shed with 503 |
| `queue_timeout` | `1s` | waiting longer gives 503 |

## Proxying

Requests and responses stream: neither direction ever holds a whole
body. A slow upstream stops the gateway reading from the client and a
slow client stops it reading from the upstream, so memory per request
is bounded by a few buffers whatever the body size.

On the way up the gateway removes hop-by-hop fields (`Connection`,
`Keep-Alive`, `TE`, `Trailer`, `Transfer-Encoding`, `Upgrade`,
`Proxy-*` and any field named in `Connection`), and adds:

- `X-Forwarded-For`, `X-Forwarded-Proto`, `X-Forwarded-Host`. Values
  from a trusted proxy are extended; from anyone else they are
  replaced, so clients cannot forge them.
- `Via: 1.1 shardnet-gateway`, on requests and on responses.
- `X-Request-ID`: kept if the client sent a sane one (1 to 128 of
  `A-Z a-z 0-9 . _ : -`), otherwise a new random id. The response
  carries it too.

Upstream connections are kept alive and reused per endpoint, most
recently used first. A `Connection: Upgrade` request (WebSocket or
otherwise) is forwarded with its upgrade fields; once the upstream
answers 101, bytes are relayed both ways with backpressure until either
side closes or `tunnel_idle_timeout` passes without traffic.

### Errors

The gateway's own errors have a JSON body and `Cache-Control: no-store`:

```json
{"error": {"status": 504, "reason": "Gateway Timeout",
           "detail": "upstream 'api' did not answer within 30s",
           "request_id": "6f1c..."}}
```

| status | when |
| --- | --- |
| 400 | malformed or unsafe path |
| 403 | client address refused globally or by the route |
| 404 | no route matches |
| 405 | method not in the route's `allowed_methods` |
| 413 | body larger than `max_body` (from `Content-Length`, or while streaming) |
| 429 | rate limit; `Retry-After` |
| 502 | connect refused, connection reset, invalid response from the upstream |
| 503 | no available endpoint, circuit breaker open (`Retry-After`), concurrency limit or queue full (`Retry-After: 1`) |
| 504 | connect timeout or no response head within `response_timeout` |

When retries run out, the client gets the last attempt's outcome: the
upstream's own response for a retryable status, or the error above.

## Load balancing

| `balancer` | behaviour |
| --- | --- |
| `round_robin` | each endpoint in turn, ignoring weights |
| `weighted_round_robin` | smooth weighted round robin (as nginx): weights 5:1:1 give `a a b a c a a`, never long runs |
| `least_connections` | fewest requests in flight relative to weight; ties rotate |
| `random_two_choices` | pick two at random, use the less loaded ("power of two choices") |
| `consistent_hash` | hash ring with virtual nodes keyed by client IP, a header or a cookie |

Consistent hashing keeps a key on the same endpoint; when an endpoint
leaves, only its keys move, and they move back when it returns.
Requests without a key are spread round robin.

Only available endpoints are candidates: healthy by the active checks
and not ejected. (An open circuit breaker refuses requests for the
whole upstream before an endpoint is picked.) An
endpoint that comes back (health checks or an ejection ending) starts
at 10% of its weight and ramps up linearly over `slow_start`.

## Resilience

- **Active health checks** probe every endpoint each `interval`; an
  endpoint is out after `fall` failed probes in a row and back after
  `rise` passes. Endpoints start healthy.
- **Outlier ejection** watches real traffic: `consecutive_5xx` or
  `consecutive_connect_failures` in a row eject an endpoint for
  `base_ejection`, doubling with each further ejection up to
  `max_ejection`.
- **Circuit breaker**: closed, consecutive failures (connect errors,
  resets, timeouts, 5xx) are counted; `failure_threshold` of them open
  it and requests fail fast with 503 for `open_timeout`. Then it is
  half-open: up to `half_open_requests` trials at a time;
  `success_threshold` successes close it, one failure reopens it.
- **Retries** only happen when they cannot repeat a side effect: any
  request whose connect failed (nothing was sent), and idempotent
  methods (`GET HEAD OPTIONS TRACE PUT DELETE`) otherwise, provided no
  request body has been streamed yet (bodies are not buffered, so they
  cannot be replayed). Each retry prefers an endpoint the request has
  not tried, waits a full-jitter backoff, and must fit the upstream's
  retry budget.

## Reloading

SIGHUP or `POST /reload` rereads the config file. The new
configuration is built completely before anything changes; then it is
swapped in with a single assignment. Requests already running finish
on the configuration they started with; new requests use the new one.

What carries over for anything that did not change:

- endpoint health, ejection state and slow start (by upstream and
  address);
- idle keep-alive connections of unchanged endpoints;
- circuit breakers and retry budgets of upstreams whose settings are
  unchanged;
- rate limit buckets and concurrency limits of routes whose policy is
  unchanged.

Connections to endpoints that were removed are closed once their
requests finish. A config that fails to load or validate is rejected
and the running one stays; the failure is logged, counted in
`gateway_config_reloads_total{result="error"}` and returned by
`/reload`. Listener timeouts and limits apply to new client
connections; listener and admin addresses need a restart.

## Admin API

Served on its own listener so it never mixes with proxied traffic.

| endpoint | answer |
| --- | --- |
| `GET /status` | JSON: `generation`, `loaded_at`, `listeners`, `connections`, `draining`, `routes`, and per upstream its balancer, circuit breaker, retry budget and endpoints (health, ejection, in flight, slow start, request and failure counts, pool usage) |
| `GET /metrics` | Prometheus text format |
| `POST /reload` | `{"ok": true, "generation": 2, "error": null}`, or 422 with the error |
| `GET /healthz` | `{"status": "ok", "generation": 1}`; 503 `{"status": "draining"}` during shutdown |

## Metrics

| metric | labels | type |
| --- | --- | --- |
| `gateway_requests_total` | `route`, `status_class`, `upstream` | counter |
| `gateway_request_duration_seconds` | `route` | histogram, whole exchange including the body |
| `gateway_upstream_response_seconds` | `upstream` | histogram, time to the upstream's response head |
| `gateway_retries_total` | `route`, `upstream` | counter |
| `gateway_ejections_total` | `upstream` | counter |
| `gateway_rejected_total` | `route`, `reason` | counter: `access`, `method`, `body_size`, `rate_limit`, `concurrency`, `circuit_open` |
| `gateway_active_requests` | | gauge |
| `gateway_active_tunnels` | | gauge |
| `gateway_active_connections` | | gauge, client connections |
| `gateway_endpoint_available` | `upstream`, `endpoint` | gauge, 1 or 0 |
| `gateway_endpoint_inflight` | `upstream`, `endpoint` | gauge |
| `gateway_circuit_breaker_state` | `upstream` | gauge: 0 closed, 1 half-open, 2 open |
| `gateway_config_generation` | | gauge |
| `gateway_config_reloads_total` | `result` | counter |

Requests that match no route are counted with `route="-"` and
`upstream="-"`.

## Client address

The client address used for access lists, rate limits, hashing and
`X-Forwarded-For` is the TCP peer, unless the peer is in
`trusted_proxies`. Then `X-Forwarded-For` is walked from the right,
skipping trusted hops, and the first untrusted address is the client.
An entry that is not an IP address stops the walk there. At most 32
hops are considered.

## Limitations

- HTTP/1.1 only, no TLS: terminate TLS in front of the gateway, and
  `X-Forwarded-Proto` is always `http`.
- Request and response trailers are not forwarded.
- A request whose body has started streaming is never retried.
- Upgraded connections (WebSockets) hold their route's concurrency slot
  for as long as they stay open.
- Listener and admin addresses change only with a restart.
- The gateway runs in one process; it does not use the
  `shardnet http --workers` SO_REUSEPORT model.
