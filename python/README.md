# shardnet for Python

Pure-Python asyncio network services, built in the same share-nothing
style as the C engine in this repository. Each service binds its own
`SO_REUSEPORT` sockets per worker, keeps a connection on the worker that
accepted it, and bounds everything a peer controls: buffers, request sizes
and idle time. At run time everything uses only the standard library
(Python 3.11+). The only dependencies are the development tools.

```bash
cd python
uv sync                      # create .venv with the dev tools
uv run shardnet --help       # list the services
uv run pytest                # run the test suite
uv run ruff check . && uv run ruff format --check . && uv run mypy
```

## Services

| Command | Package | What it is | Guide |
|---|---|---|---|
| `shardnet echo` | `shardnet.runtime` | Sharded TCP/UDP server runtime with the C engine's connection API, a forking supervisor (restarts, rolling recycle), and Prometheus metrics | [runtime.md](docs/runtime.md) |
| `shardnet http` | `shardnet.http` | HTTP/1.1 server, router, middleware, static files, RFC 6455 WebSockets and a pooling client | [http.md](docs/http.md) |
| `shardnet gateway` | `shardnet.gateway` | Reverse proxy and API gateway: load balancing, health checks, circuit breakers, retries, rate limits, hot reload | [gateway.md](docs/gateway.md) |
| `shardnet kv` | `shardnet.kv` | Redis-protocol (RESP2/RESP3) key-value store with expiry, eviction, pub/sub, transactions, snapshots and an AOF | [kv.md](docs/kv.md) |
| `shardnet mq` | `shardnet.mq` | Persistent message broker: segmented partition logs, long-poll fetch, consumer groups | [mq.md](docs/mq.md) |
| `shardnet dns` | `shardnet.dns` | DNS codec, zone files, authoritative server, caching forwarder and a dig-like client | [dns.md](docs/dns.md) |
| `shardnet bench` | `shardnet.bench` | Load generator (TCP, UDP, HTTP, RESP, line) with open-loop mode, matrix runs and regression comparison | [bench.md](docs/bench.md) |

Every server prints one machine-readable `listening ...` line once it is
ready, and drains gracefully on SIGTERM or SIGINT. `echo`, `kv` and `mq`
also read a TOML file and `SHARDNET_*` environment variables, and
`gateway` is configured by a TOML file that reloads on SIGHUP.

```bash
uv run shardnet echo --tcp-port 7000 --udp-port 7000 --workers 4 &
uv run shardnet bench run --port 7000 --conns 64 --depth 16 --duration 5

uv run shardnet kv serve --port 6380 --appendonly &
uv run shardnet kv cli -p 6380 SET greeting hello

uv run shardnet http serve --port 8080 --root ./public --workers 2 &
uv run shardnet dns query www.example.com AAAA @127.0.0.1:5353
```

`shardnet bench` speaks `snbench`'s wire format and prints the same
`RESULT` line, so it can drive the C `snserver`, and `scripts/bench.sh`
can parse its output.

## Layout

```
src/shardnet/common/    shared building blocks: typed config (TOML + env),
                        logging in the C engine's format, latency histogram,
                        units, SO_REUSEPORT socket helpers, service lifecycle
src/shardnet/<service>/ one package per service (table above)
src/shardnet/cli.py     the `shardnet` command; subcommands load lazily
tests/                  pytest suites, one directory per package
docs/                   one guide per service
```

## Engineering notes

- **Typed and linted.** `mypy --strict` over all of `src/`, and ruff with
  the bugbear, security, pylint, simplify and asyncio rule sets.
- **Tests use real sockets** on 127.0.0.1 with ephemeral ports, and never
  touch the internet. Parsers get fuzz-style split-feeding tests. Servers
  get limit, timeout and drain tests, and every CLI is run end to end as a
  subprocess. CI runs the suite on Python 3.11, 3.12 and 3.13.
- **Sans-IO protocol cores.** The HTTP, RESP, DNS and broker codecs are
  plain classes fed bytes, so they are tested without sockets and reused
  by both servers and clients.
