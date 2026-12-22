# shardnet.runtime

`shardnet.runtime` is the pure-Python twin of the C engine
(`include/shardnet/shardnet.h`, `src/server.c`). It keeps the same
sharding model, callback API, limits and counters, built on asyncio and
the standard library alone.

- [Model](#model)
- [Writing a handler](#writing-a-handler)
- [Limits and flow control](#limits-and-flow-control)
- [Running workers](#running-workers)
- [Stats and metrics](#stats-and-metrics)
- [The echo server](#the-echo-server)
- [Differences from the C engine](#differences-from-the-c-engine)

## Model

A **worker** runs on one event loop with its own `SO_REUSEPORT` TCP
and UDP sockets. The kernel spreads new connections across the workers'
listening sockets, and a worker owns every connection it accepts for the
whole life of that connection. Workers never talk to each other. The
only thing that leaves a worker is a stats snapshot.

There are two ways to run workers:

| Runtime      | Workers are             | Use it for                              |
|--------------|-------------------------|-----------------------------------------|
| `Server`     | tasks on one loop       | embedding, tests, single-core services  |
| `Supervisor` | one forked process each | using every core, crash isolation       |

Both are `shardnet.common.lifecycle.Service`s, so `run_service()` starts
one, waits for SIGINT or SIGTERM, and drains it:

```python
from shardnet.common.lifecycle import run_service
from shardnet.runtime import Handler, RuntimeConfig, Supervisor

class Upper(Handler):
    def on_data(self, conn, data):
        conn.send(bytes(data).upper())
        return len(data)

await run_service(Supervisor(Upper(), RuntimeConfig(tcp_port=7000, workers=4)),
                  drain=5.0)
```

## Writing a handler

Subclass `Handler` and override what you need. The callbacks mirror
`sn_handler`:

| Callback                         | When                                              |
|----------------------------------|---------------------------------------------------|
| `on_open(conn)`                  | a connection was accepted                         |
| `on_data(conn, data) -> int`     | bytes arrived; return how many you consumed       |
| `on_close(conn)`                 | the connection is going away (exactly once)       |
| `on_datagram(endpoint, data, addr)` | a UDP datagram arrived                         |
| `on_writable(conn)`              | queued output fell back below half the limit      |
| `on_shutdown(conn)`              | a graceful stop began; by default `conn.close()`  |

`on_data` is required when TCP is enabled and `on_datagram` when UDP is;
a worker refuses to start otherwise.

**Consuming input.** Return the number of bytes you used. Anything you
leave is kept and passed again, followed by new data, on the next call,
which makes framing straightforward:

```python
class Lines(Handler):
    def on_data(self, conn, data):
        end = bytes(data).rfind(b"\n") + 1
        for line in bytes(data[:end]).splitlines():
            conn.send(line[::-1] + b"\n")
        return end          # keep the partial line for next time
```

Return `-1` (`handler.CLOSE`) to close the connection. An exception
raised from `on_data` is logged and closes the connection as well.

`data` is often a view of a buffer the worker reuses for the next read.
It is only valid during the call, so copy it with `bytes(data)` to keep
it. `conn.send()` makes its own copy.

**The connection.** `Connection` offers:

- `send(data)`: queues output. It raises `ConnectionClosedError` once
  the connection is closing.
- `close()`: closes after every queued byte is flushed.
- `abort()`: closes now and discards queued output.
- `id`: unique within the process. The worker index is in the top bits.
- `worker`: the worker index.
- `peer`: the remote address.
- `user`: a free slot for your per-connection state.
- `pending_out`, `writable`, `get_extra_info()`.

While `on_close` runs, `send()` raises and `close()` does nothing, so
cleanup code cannot re-enter the close path. `on_close` can run inside
your own `send()` (when the socket is broken) or `close()`, so do not
assume that state from before the call is still valid afterwards.

**Per-worker handlers.** Instead of one shared handler, you can pass a
factory: `Server(lambda index: MyHandler(index), config)`. Each worker
then gets its own instance, with no locking between workers.

## Limits and flow control

`RuntimeConfig` carries the limits of `sn_config`, with the same
defaults and the same validation as `sn_server_create`:

| Field                  | Default | Meaning                                         |
|------------------------|---------|-------------------------------------------------|
| `workers`              | 1       | worker count (max 1024)                         |
| `max_conns_per_worker` | 10000   | further accepts are closed and counted `rejected` |
| `read_chunk`           | 64 KiB  | bytes per read                                  |
| `max_pending_out`      | 1 MiB   | backpressure high-water mark                    |
| `max_pending_in`       | 1 MiB   | unconsumed input above this closes the connection |
| `udp_max_datagram`     | 2048    | larger datagrams are dropped and counted        |
| `idle_timeout`         | 0 (off) | seconds without reads or sends before closing   |
| `backlog`              | 1024    | listen backlog                                  |

- **Backpressure.** Once more than `max_pending_out` bytes are queued,
  the worker stops reading from that connection (`read_pauses` counts
  each episode). It resumes once the queue drains to half, then calls
  `on_writable`. Handlers that echo or answer requests are throttled
  automatically. A handler that produces output on its own should check
  `conn.writable` and continue from `on_writable`.
- **Half-close.** When the peer shuts down its sending side, any
  unconsumed input is dropped. Queued output is still flushed before the
  connection closes.
- **Idle timeouts.** Each worker keeps its connections in
  least-recently-active order and runs a single timer, set for the
  oldest connection. A sweep therefore touches only the connections that
  have expired: the cost is O(1) per connection, independent of how many
  are open.

## Running workers

### In process: `Server`

`Server(handler, config)` starts `config.workers` workers on the running
loop. Worker 0 binds the configured ports, and port 0 picks free ones.
The other workers join its reuseport group. `stats(worker=None)` returns
one worker's counters or the sum of all of them.

### Forked: `Supervisor`

`Supervisor(handler, config, drain=5.0, restart=RestartPolicy(), ...)`
forks one process per worker. Worker 0 starts first, so that the others
can reuse the port it picked.

- **Graceful stop.** On `stop(drain)` (SIGTERM or SIGINT under
  `run_service`), every worker stops listening and calls `on_shutdown`
  for each connection. After `drain` seconds it closes whatever remains.
  A worker that has not exited `kill_grace` seconds later is sent
  SIGKILL.
- **Crash restarts.** A worker that exits unexpectedly is restarted
  after an exponential backoff (`backoff_initial`, doubled per recent
  crash, capped at `backoff_max`). When a slot crashes more than
  `max_restarts` times within `window` seconds, it is given up.
  `wait_failed()` returns once every slot has been given up.
- **Recycling.** `recycle(drain=None)` replaces the processes one slot
  at a time. Each new process must report ready before the old one
  drains, so the port always has a listener. Counters carry over. If a
  replacement fails to start, the old process keeps serving and
  `WorkerStartError` is raised.
- **Stats.** Workers push their counters and connection-lifetime
  histograms over a socketpair as JSON lines, and also answer on
  request. `collect_stats()` and `collect_reports()` include the totals
  of every dead process in the slot, so restarts lose at most one report
  interval of counts.
- **Fork safety.** The child clears the inherited running loop and
  wakeup fd. It ignores SIGINT and SIGHUP, so a terminal's signals reach
  only the supervisor. It closes every inherited descriptor it does not
  own, including those registered with `close_in_child(fd)`, such as a
  metrics listener. Forking happens before the child creates any loop or
  thread.
- **CPU pinning.** With `pin_cpus=True`, worker *i* runs on the *i*-th
  CPU it is allowed to use.

The handler must survive `fork()`: create sockets, threads and clients
in `on_open` or lazily, not in `__init__`.

## Stats and metrics

`Stats` has the fields of `sn_stats`: `accepted rejected closed active
timeouts bytes_in bytes_out read_pauses pending_out udp_in udp_out
udp_dropped`. `aggregate()` sums them, and `format()` renders
snserver's `active=… accepted=…` line.

`shardnet.runtime.metrics` is a small Prometheus client:

- `Counter`, `Gauge` and `Histogram`, with labels and a cap on the
  number of series. Histograms are backed by
  `shardnet.common.histogram`.
- A `Registry` that renders text exposition format 0.0.4.

`RuntimeExporter` publishes a runtime's stats as one series per worker
under the `shardnet_` prefix:

- `connections_accepted_total`
- `connections_active`
- `received_bytes_total`
- `udp_dropped_datagrams_total`
- …and the rest of the `sn_stats` fields.

It adds `connection_duration_seconds` (a histogram), and, under a
supervisor, `worker_restarts_total` and `worker_up`. `MetricsServer`
serves a registry at `/metrics`, and a health check at `/healthz`, on
plain asyncio streams. It bounds request size, client count and read
time.

`RuntimeService(runtime, stats_interval=..., metrics_port=...)` wires
these around either runtime. It logs a stats line every interval and
once at exit. With JSON logs, each stats record also carries the
counters as numbers (`stats`) and a `final` flag.

## The echo server

`shardnet echo` is the Python counterpart of `snserver`:

```console
$ shardnet echo --tcp-port 7000 --udp-port 7000 --workers 4 --drain 5s \
      --stats-interval 10s --metrics-port 9100
listening tcp=7000 udp=7000 workers=4
```

| Option | Default | |
|---|---|---|
| `--host` | 0.0.0.0 | bind address |
| `--tcp-port`, `--udp-port` | 7000 | 0 = any free port, -1 = off |
| `--workers` | 0 | 0 = one per CPU |
| `--in-process` | off | run all workers on one loop |
| `--pin-cpus` | off | pin each worker process to a CPU |
| `--max-conns` | 10000 | connections per worker |
| `--idle` | 0 | idle timeout, 0 = off |
| `--max-pending-in`, `--max-pending-out` | 1MiB | input limit, backpressure mark |
| `--read-chunk` | 64KiB | bytes per read |
| `--udp-max-datagram` | 2048 | largest datagram echoed |
| `--drain` | 5s | graceful stop deadline |
| `--start-timeout` | 10s | how long a worker may take to start |
| `--max-restarts`, `--restart-window` | 5, 60s | crash-loop limit |
| `--restart-backoff`, `--restart-backoff-max` | 100ms, 5s | restart delays |
| `--stats-interval` | 0 | stats log period, 0 = only at exit |
| `--metrics-host`, `--metrics-port` | 127.0.0.1, -1 | `/metrics` endpoint, -1 = off |
| `--log-level`, `--log-format` | info, text | `json` for structured logs |
| `--config` | | TOML file |

Sizes accept units (`64KiB`, `1MiB`) and durations accept `250ms`, `30s`
or `1m`.

**Settings from a file or the environment.** Every option can also be
set in a TOML file, either at the top level or in an `[echo]` table
(which wins). It can also be set as a `SHARDNET_ECHO_<OPTION>`
environment variable, for example `SHARDNET_ECHO_MAX_CONNS=500`. Flags
override the environment, and the environment overrides the file.

**Signals.**

- **SIGTERM, SIGINT:** drain, log the final stats, and exit 0.
- **SIGHUP:** recycle the worker processes one at a time. In-process
  mode ignores it, since there are no worker processes.

**Exit status.**

| Status | Meaning |
|---|---|
| 0 | clean stop |
| 1 | could not start (port in use, say), or every worker crash-looped |
| 2 | bad options |

## Differences from the C engine

- **Peer EOF.** After the peer half-closes, the connection's state is
  `CLOSING`; in C it stays `OPEN` until the flush completes. Sends after
  peer EOF raise instead of being queued.
- **Bytes sent.** `bytes_out` counts bytes handed to the transport.
  Output discarded by a peer reset is still counted.
- **Running out of descriptors.** On EMFILE, asyncio pauses accepting
  for about a second. The C engine retries on the next readiness event.
- **Reports and crashes.** A crashed worker process loses the counters
  it gathered since its last report (one report interval, 1 s by
  default).
- **Connections at a stop.** Connections still in a worker's accept
  queue when it stops listening are reset, as in C. During recycling the
  port keeps a listener, but those queued connections are still reset
  unless the kernel's `net.ipv4.tcp_migrate_req` is enabled.
- **Recycling code.** Recycling forks from the supervisor, so it gets
  fresh processes running the same code. It does not load new code.
- **Listen backlog.** asyncio's `create_server(sock=...)` calls
  `listen()` again with its own backlog (100 by default). The runtime
  passes `backlog` explicitly to keep the configured one.
