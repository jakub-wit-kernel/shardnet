# shardnet: share-nothing network services for Linux, in Python and C

[![CI](https://github.com/jakub-wit-kernel/shardnet/actions/workflows/ci.yml/badge.svg)](https://github.com/jakub-wit-kernel/shardnet/actions/workflows/ci.yml)
![Python 3.11 | 3.12 | 3.13](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue)
![Typed: mypy --strict](https://img.shields.io/badge/typed-mypy%20--strict-blue)
![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue)

shardnet is a family of high-concurrency network servers built on one
idea: **share nothing**. Every worker owns its event loop and its own
`SO_REUSEPORT` sockets, and the kernel spreads connections across workers.
A connection lives on one worker for its whole life, so the hot path needs
no locks and no cross-worker coordination.

The repository has two halves:

- **[shardnet for Python](python/README.md)** (`python/`): seven
  production-style asyncio services behind one `shardnet` command. They
  include an HTTP/1.1 and WebSocket server, an API gateway, a
  Redis-protocol key-value store, a message broker, a DNS server, a
  sharded server runtime and a load generator. Everything uses only the
  standard library at run time.
- **The C engine** (`src/`, `include/`, `apps/`): a small,
  dependency-free C11 library for epoll-based TCP/UDP servers, with an
  echo server (`snserver`) and a pipelined load generator (`snbench`).

## Python services

| Command | What it is | Guide |
|---|---|---|
| `shardnet http` | HTTP/1.1 server with a sans-IO parser (request-smuggling defences), router, middleware (CORS, compression, request ids), static files with ranges and conditional requests, RFC 6455 WebSockets, and a pooling client | [http.md](python/docs/http.md) |
| `shardnet gateway` | Streaming reverse proxy: host/path/header routing; round-robin, weighted, least-connections, power-of-two and consistent-hash balancing; active and passive health checks; circuit breakers; budgeted retries; rate limits; CIDR policy; zero-downtime SIGHUP reload; admin API with Prometheus metrics | [gateway.md](python/docs/gateway.md) |
| `shardnet kv` | Redis-compatible (RESP2/RESP3) key-value store with 148 commands across strings, lists, hashes, sets and skip-list sorted sets. Adds expiry, `maxmemory` eviction, pub/sub, MULTI/EXEC/WATCH, blocking list ops, snapshots and an append-only file, plus a redis-cli-like client | [kv.md](python/docs/kv.md) |
| `shardnet mq` | Persistent message broker: CRC-framed binary protocol, segmented partition logs with sparse indexes and crash recovery, retention, long-poll fetch, consumer groups with rebalancing and fenced offset commits | [mq.md](python/docs/mq.md) |
| `shardnet dns` | DNS codec, zone-file parser, authoritative UDP/TCP server (wildcards, delegations, truncation), caching forwarder with spoofing defences and negative caching, and a dig-like client | [dns.md](python/docs/dns.md) |
| `shardnet echo` | Sharded server runtime with the C engine's connection API and its limits, backpressure and O(1) idle timeouts. A forking supervisor handles crash restarts and rolling recycles; also exports Prometheus metrics | [runtime.md](python/docs/runtime.md) |
| `shardnet bench` | Load generator for TCP, UDP, HTTP, RESP and line protocols. Closed- and open-loop load with coordinated-omission correction, multi-process runs, matrix scenarios, and regression comparison between reports | [bench.md](python/docs/bench.md) |

```bash
cd python
uv sync                                         # dev environment
uv run shardnet --help

uv run shardnet kv serve --port 6380 --appendonly &
uv run shardnet kv cli -p 6380 SET greeting hello

uv run shardnet http serve --port 8080 --root ./public --workers 2 &
uv run shardnet echo --tcp-port 7000 --udp-port 7000 --workers 4 &
uv run shardnet bench run --port 7000 --conns 64 --depth 16 --duration 5
```

Every server prints one machine-readable `listening ...` line when ready
and drains gracefully on SIGTERM. Protocol cores (HTTP, RESP, DNS, the
broker's frames) are sans-IO classes, so servers and clients share them
and they are tested without sockets. See
[python/README.md](python/README.md) for configuration and layout.

## C engine

### Highlights

- **Non-blocking I/O on epoll**, level-triggered, with fairness limits: one
  read per readiness event, bounded accept and `recvmmsg` batches.
- **TCP and UDP.** UDP reads up to 32 datagrams per syscall with `recvmmsg`.
- **Connection management:**
  - O(1) pooled connection objects
  - an admission limit
  - idle timeouts via an O(1) LRU list
  - peer half-close with output flush
  - close-after-send
- **Backpressure.** Reading pauses when unsent output passes a threshold and
  resumes at half (hysteresis), so a peer that never reads can't grow server
  memory without bound.
- **Memory-lean.** Reads go to a shared per-worker scratch buffer; only
  unconsumed input and unsent output are buffered, and buffers are freed
  when they drain. Measured cost: **about 106-143 bytes of user-space memory
  per idle connection**.
- **Graceful shutdown.** Stop accepting, flush, close, and force-close at a
  deadline.
- **Robustness details:**
  - deferred frees, so a connection closed earlier in an `epoll_wait` batch
    is never touched again
  - a close handler cannot re-enter the close path
  - `EMFILE` shedding with a reserved spare fd
  - `MSG_NOSIGNAL` throughout
  - all signals blocked in workers
- **Observability:** per-worker atomic counters and a leveled, thread-tagged
  logger.

### Quick start

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
(cd build && ctest --output-on-failure)        # unit + integration + end-to-end

./build/snserver --tcp-port 7000 --udp-port 7000 --workers 4 --stats-sec 5 &
./build/snbench --port 7000 --conns 64 --size 128 --depth 8 --duration 5
./build/snbench --port 7000 --udp --conns 32 --size 64
kill %1                                         # SIGTERM: graceful drain
```

Sanitizer builds: `-DSN_SANITIZE=address,undefined` or
`-DSN_SANITIZE=thread`.

### Using the library

```c
#include <stdio.h>
#include "shardnet/shardnet.h"

/* Line-oriented upper-casing server: shows partial consumption. */
static ssize_t on_data(sn_conn *c, const uint8_t *d, size_t len, void *ud)
{
	size_t used = 0;
	(void)ud;
	for (size_t i = 0; i < len; i++) {
		if (d[i] != '\n')
			continue;
		char line[256];
		size_t n = i + 1 - used < sizeof(line) ? i + 1 - used : sizeof(line);
		for (size_t k = 0; k < n; k++)
			line[k] = (char)(d[used + k] >= 'a' && d[used + k] <= 'z'
					 ? d[used + k] - 32 : d[used + k]);
		sn_conn_send(c, line, n);
		used = i + 1;
	}
	return (ssize_t)used;	/* a partial line stays buffered */
}

int main(void)
{
	sn_handlers h = { .on_data = on_data };
	sn_config cfg;
	sn_server *s;

	sn_config_init(&cfg);
	cfg.tcp_port = 7001;
	cfg.idle_timeout_ms = 30000;
	if (sn_server_create(&cfg, &h, NULL, &s) || sn_server_start(s))
		return 1;
	printf("listening on %d\n", sn_server_tcp_port(s));
	getchar();			/* press Enter to stop */
	sn_server_stop(s, 2000);
	sn_server_destroy(s);
	return 0;
}
```

Every callback for a connection runs on that connection's worker thread.
`sn_conn_*` functions must be called from inside a callback. See
[include/shardnet/shardnet.h](include/shardnet/shardnet.h) and
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

### Measured results

**Memory** (`scripts/idle_memory.py`): server RSS grew **106 bytes per idle
connection** with 5,000 connections in the dev sandbox, and **143 bytes** with
10,000 on a GitHub-hosted runner. It did not grow after every connection
echoed a message and went idle again. Kernel socket memory is not included.

**GitHub-hosted runner** (2 vCPU, Linux 7.0, same matrix, 5 s per row; CI
run 45348937313): a single connection did 47.5k round trips/s at a p50 of
21 µs. 64 pipelined connections reached 441k req/s, and 64 KiB messages
moved 4.2 GB/s through the loopback echo. Every run's job summary has the
full table.

**Throughput and latency** (`scripts/bench.sh`): 2-vCPU development sandbox,
Linux 6.18, 2 server workers, with client and server **on the same 2 CPUs**.
Tail latencies here are dominated by CPU contention between the two
processes.

| proto | conns | size | depth | req/s | MB/s | p50 µs | p99 µs |
|---|---|---|---|---|---|---|---|
| tcp | 1 | 64 | 1 | 28,269 | 1.8 | 34 | 67 |
| tcp | 64 | 64 | 1 | 208,805 | 13.4 | 85 | 4,391 |
| tcp | 64 | 64 | 16 | 437,090 | 28.0 | 1,262 | 8,782 |
| tcp | 64 | 4096 | 4 | 300,287 | 1,230 | 291 | 5,833 |
| tcp | 64 | 65536 | 2 | 58,614 | 3,841 | 1,360 | 8,520 |
| tcp | 1000 | 128 | 1 | 210,069 | 26.9 | 4,522 | 11,403 |
| udp | 64 | 64 | 1 | 281,637 | 18.0 | 65 | 4,162 |

`snbench` is a closed-loop generator, so its percentiles are subject to
coordinated omission (see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) §9).
`shardnet bench --rate` runs the same workloads open-loop, prints
`snbench`'s `RESULT` line, and can drive `snserver` directly.

## Testing and CI

**Python:** about 3,500 pytest tests with 94% line coverage. They use real
sockets on 127.0.0.1 with ephemeral ports and never touch the internet.
Coverage includes:
- fuzz-style split-feeding of the protocol parsers;
- limit, timeout and graceful-drain tests for every server;
- crash recovery for the broker log and the key-value AOF;
- every CLI run end to end as a subprocess.

**C:**

| Suite | What it covers |
|---|---|
| `test_buf`, `test_pool`, `test_hist` | buffer compaction and growth, pool exhaustion and reuse, histogram bucket math, nearest-rank percentiles, and percentile error < 1/32 against exact sorting |
| `test_server` (17 cases) | echo of 8 MiB with partial writes; 256 concurrent connections spread over workers; backpressure bound; idle timeout; connection limit; half-close flush; partial input consumption; input limit; close-after-reply; on_close cannot re-enter close; graceful and deadline-forced shutdown; UDP echo and oversize drop; config validation, including size bounds; port conflict |
| `e2e_bench` | real `snserver` process + `snbench` over TCP and UDP, then a SIGTERM drain |

CI on every push:

| Job | Checks |
|---|---|
| Python lint and types | `ruff check`, `ruff format --check`, `mypy --strict` |
| Python tests | pytest on 3.11, 3.12 and 3.13, with coverage and JUnit reports |
| Python package | sdist and wheel build, installed into a clean environment and run |
| C tests | gcc and clang, each plain, with ASan+UBSan, and with ThreadSanitizer |
| valgrind, clang-tidy | memcheck over every C suite; static analysis with warnings as errors |
| Benchmark | idle-connection memory and the throughput/latency matrix, published in the job summary |

## Layout

```
python/src/shardnet/   Python services: http, gateway, kv, mq, dns,
                       runtime, bench, plus common building blocks
python/tests/          pytest suites, one directory per package
python/docs/           one guide per service
include/shardnet/      C public API: shardnet.h, hist.h, log.h
src/                   C reactor (server.c), buf, pool, hist, log
apps/                  snserver (echo server), snbench (load generator)
tests/                 C unit and integration tests (TAP output)
scripts/               e2e.sh, bench.sh, idle_memory.py
docs/                  ARCHITECTURE.md (C engine design)
```

## License

Apache-2.0. See [LICENSE](LICENSE).
