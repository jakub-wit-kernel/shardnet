# shardnet bench

`shardnet bench` is a load generator and benchmark reporting toolkit. It
drives a server over TCP echo, UDP echo, HTTP/1.1, RESP (Redis protocol)
or a line protocol, in a closed or an open loop, across one or more
processes, and reports latency from the same log-linear histogram as the
C `snbench`. Its last line of text output is `snbench`'s `RESULT` line,
byte for byte in format, so `scripts/bench.sh`-style parsing works with
either tool.

```bash
uv run shardnet bench run --port 7000 --conns 64 --depth 16
uv run shardnet bench matrix scenario.toml --output report.md --json report.json
uv run shardnet bench compare base.json new.json --threshold p99=10% --threshold rps=-5%
```

The package only depends on `shardnet.common`. Its protocol clients are
deliberately minimal and separate from the shardnet servers, so a bug in a
server's parser cannot hide behind the same bug in the benchmark.

## `run`: one load test

```
shardnet bench run --proto tcp|udp|http|resp|line --host H --port P
                   --conns N --depth N --size BYTES
                   --duration T --warmup T [--rate R] [--processes N]
                   [--ramp T] [--timeout T] [--connect-timeout T]
                   [--format text|json|csv|markdown] [--output FILE]
                   [--series-csv FILE] [--chart] [--ascii] [--progress]
                   [--name NAME]
```

Defaults follow `snbench`: 32 connections, 64-byte messages, depth 1,
5 s measured after a 1 s warm-up. Sizes take units (`4KiB`, `1MB`) and
durations too (`250ms`, `1m30s`).

| protocol | request | reply | outcome codes |
|---|---|---|---|
| `tcp` | `size` bytes of `r` | the same bytes, delimited by length | `ok` |
| `udp` | `size` bytes, first 8 a sequence tag | the echoed datagram | `ok`; unanswered after `--udp-loss` (200 ms) counts as *lost* |
| `http` | `--method` (GET, HEAD, POST, PUT, DELETE) `--path`, `--header 'Name: value'` (repeatable); POST and PUT send a `size`-byte body | HTTP/1.1, Content-Length or chunked, keep-alive | the status code |
| `resp` | weighted mix of PING, GET and SET (`--resp-ops get=9,set=1`) over `--keyspace` keys, SET values of `size` bytes | any RESP2 reply, or the RESP3 null | `ok`, `err`, `int`, `bulk`, `nil`, `array` |
| `line` | `--line TEXT` plus `\n` (default: `size - 1` bytes of `r`) | one line | `ok`; `err` for lines starting with `ERR` or `-ERR` |

`tcp` and `udp` are byte-compatible with `snbench`, so they drive the C
`snserver` directly:

```bash
build/snserver --host 127.0.0.1 --tcp-port 7000 --udp-port 7001 &
uv run shardnet bench run --port 7000 --conns 32 --size 128 --depth 8 --processes 2
uv run shardnet bench run --proto udp --port 7001 --conns 16
```

`--depth` pipelines requests on every connection (for HTTP this is HTTP
pipelining; replies come back in order). UDP keeps one datagram in flight
per socket, as `snbench` does.

### Errors

Failures are counted by category, once per failed connection, which is
then replaced with exponential backoff:

| category | meaning |
|---|---|
| `connect` | the connection was refused, unreachable or timed out (`--connect-timeout`); UDP reports ICMP refusals here |
| `timeout` | no progress on an outstanding request for `--timeout` (default 5 s) |
| `protocol` | the reply was malformed, oversized or unsolicited |
| `closed` | the server closed with requests outstanding |

An HTTP response with `Connection: close` is not an error: the client
stops sending on that connection, drains it and reconnects. Reconnects
are shown in the text report because they cost throughput. As with
`snbench`, the exit status is 1 when no request completed or any error
occurred.

### Load models

**Closed loop** (the default, `--rate 0`): every connection keeps
`--depth` requests in flight and sends a new one as soon as a reply
arrives. This finds the maximum throughput, but its latency percentiles
suffer from *coordinated omission*: while the server stalls, the client
stops sending, so the requests that would have waited are never
measured.

**Open loop** (`--rate R`): requests are issued at a constant total rate
of `R` per second, whatever the server does, and every latency is
measured from the request's *intended* send time on that schedule. If
all pipeline slots are busy, due requests wait for a free slot, and that
waiting time is part of their latency. This is the correction for
coordinated omission. The schedule is computed with exact integer
arithmetic, so it does not drift over long runs. If the server cannot
keep up, the report shows the offered and achieved rates and how many
requests were still unsent at the end; their latency is not in the
histogram, so the true tail is worse than reported.

`--warmup` runs the load without recording it. `--ramp T` opens the
connections evenly over `T` seconds instead of all at once; a ramp
longer than the warm-up shows up in the per-second series.

### Scaling across processes

One Python event loop saturates a CPU core well before a fast server
does. `--processes N` forks `N` workers, each with its own event loop,
and shares the connections and the rate between them as `snbench`
spreads connections over threads. All workers start their warm-up and
measurement at the same instant on the shared monotonic clock, send
their histograms and time series back as JSON over a pipe, and the
parent merges them exactly.

Ctrl-C ends a run early and still reports what was measured, marked
`(interrupted)`; with several processes, a second Ctrl-C aborts.

### Output

`--format text` (the default) mirrors `snbench`:

```
tcp 127.0.0.1:7000  processes=2 conns=32 size=128 depth=8  1.0s
  requests   243640  (243222 req/s, 31.1 MB/s received)
  latency us p50 843.8  p90 1589.2  p99 3375.1  p99.9 5308.4  max 7348.0  mean 1029.1
  errors 0  lost 0
RESULT proto=tcp conns=32 size=128 depth=8 reqs=243640 rps=243222 mbps=31.1 p50_us=843.8 p99_us=3375.1 p999_us=5308.4 errors=0 lost=0
```

followed, where relevant, by errors by category, reply codes, reconnects
and the open-loop summary. `--chart` adds a per-second throughput
sparkline and a latency distribution with one bar per power-of-two
latency range (`--ascii` for terminals without Unicode). `--progress`
prints one line per second of the measurement to stderr.

`json` keeps everything: the workload, the headline metrics, the merged
histogram and the per-second series (requests, bytes, errors and a
histogram per second). `csv` gives one row per run with every metric and
the errors by category. `markdown` produces the `scripts/bench.sh` table,
plus a per-second table. With `--output FILE` the chosen format goes to
the file and the text report still goes to the terminal. `--series-csv
FILE` writes the per-second series (requests/s, MB/s, p50, p99, errors,
UDP losses) as CSV for plotting; the JSON output carries the same summaries under
`series`.

## `matrix`: scenarios against a target server

A scenario file describes the server to start, the defaults, and the
runs; `matrix` starts the server, runs every row against it, stops it
with SIGTERM and requires a clean exit, then writes a report. It
automates what `scripts/e2e.sh` and `scripts/bench.sh` do by hand.

```toml
# A bench.sh-style matrix against the C echo server.
name = "snserver-echo"
description = "TCP and UDP echo through the C engine, 2 server workers."
repeat = 3                    # run each row 3 times, report the median

[target]
command = "build/snserver --host 127.0.0.1 --tcp-port 0 --udp-port 0 --workers 2 --max-conns 20000"
ports = "listening"           # read name=port pairs from the ready line
ready_pattern = "^listening"  # snserver prints: listening tcp=N udp=M
ready_timeout = "10s"
stop_signal = "SIGTERM"
stop_timeout = "10s"
stop_pattern = "stopped"      # snserver logs this after draining
expect_exit = 0

[target.env]
SHARDNET_EXAMPLE = "1"        # extra environment for the server

[defaults]                    # applied to every run below
duration = "3s"
warmup = "1s"
processes = 2

[[runs]]
name = "single connection"
conns = 1
processes = 1                 # a run needs at least one connection per process

[[runs]]
name = "udp"
proto = "udp"                 # uses the target's udp port
conns = 64

[[runs]]
name = "open loop 20k"
conns = 64
rate = 20000

[matrix]                      # cartesian product: 2 x 2 x 2 = 8 more runs
conns = [64, 1000]
size = [64, 4096]
depth = [1, 16]
```

Target settings:

| key | default | meaning |
|---|---|---|
| `command` | (required) | a string (split like a shell would) or a list |
| `ports` | `"listening"` | `listening`: every `name=number` pair on the ready line is a port. `free`: each `{name}` placeholder in the command is replaced with a free port (a UDP one if the name contains `udp`) |
| `ready_pattern` | `"^listening\b"` | regular expression marking readiness; empty with `ports = "free"` means "every TCP port accepts a connection" |
| `ready_timeout` | `10s` | give up (and kill the server) after this long |
| `stop_signal` | `"SIGTERM"` | or `SIGINT` |
| `stop_timeout` | `10s` | kill the server if it has not exited by then; the run fails |
| `stop_pattern` | `""` | if set, must appear in the server's output after it stops |
| `expect_exit` | `0` | the exit status of a clean shutdown |
| `env`, `inherit_env` | `{}`, `true` | extra environment, and whether to keep the caller's |
| `cwd` | caller's directory | working directory, relative to the scenario file |

With `ports = "free"` the command could be
`["./myserver", "--port", "{port}", "--admin-port", "{admin}"]`.

A run chooses its port by protocol: the `udp` port for UDP runs, a port
named after the protocol if there is one, then `tcp`, then `port`. Set
`port = "{admin}"` to pick a named port explicitly. Without a `[target]`,
runs go to the `host` and `port` they name, for a server that is
already running.

Runs from `[[runs]]` come first, then the `[matrix]` product. Matrix rows
are named after the settings that vary (`conns=64 size=4096 depth=16`),
which keeps names stable between reports so that `compare` can match
them. All rows are validated when the file is loaded, before the server
starts.

`repeat = N` (or `--repeat N`) runs every row N times and reports the
median attempt by throughput, which makes reports much more stable from
one day to the next; the report lists the spread of the attempts. If any
attempt had errors, that attempt is reported instead, so a flaky failure
is never hidden behind a clean median.

```
shardnet bench matrix scenario.toml [--output report.md] [--json report.json]
                      [--series-csv series.csv]
                      [--set KEY=VALUE ...] [--repeat N] [--only REGEX]
                      [--dry-run] [--quiet]
                      [--no-series] [--chart] [--ascii]
```

Each row's text report is printed as it completes. The Markdown report
has the host, the target command and ports, the `bench.sh` table, a
per-second table for each run, and the target's shutdown status. The
JSON report holds every run in full plus the same metadata. `--set`
overrides a setting in every row (`--set duration=1s` for a quick CI
run), and `--only REGEX` runs just the rows whose name matches, to
re-check one row of a large matrix. The command exits 1 if any row failed to run or had errors, or the
target did not start or stop cleanly; the report then says why, with the
tail of the server's output.

## `compare`: regression checks

```
shardnet bench compare base.json new.json [--threshold METRIC=LIMIT ...]
                       [--min-delta METRIC=AMOUNT ...] [--allow-missing]
                       [--format text|markdown] [--output FILE]
```

Both files may be single runs (`run --format json`) or matrix reports;
runs are matched by name. The table lists `rps`, `p50_us`, `p99_us`,
`p999_us` and `errors` for every run, plus any metric with a threshold,
with the base and new values, the change and a verdict.

A threshold limits how far a metric may move in its bad direction:
`p99=10%` lets p99 latency rise by 10%, `rps=-5%` lets throughput fall by
5%, `errors=0` allows no new errors, and `p99=200us` is an absolute
limit. A sign pointing the good way (`p99=-10%`, `rps=+5%`) is rejected.
Metric names: `rps`, `mbps`, `reqs`, `p50`, `p90`, `p99`, `p999`,
`max`, `mean` (latencies in microseconds), `errors`, `lost`.

Benchmarks are noisy, so a change must also exceed a minimum absolute
delta before it counts: 5 µs for latencies by default, and
`--min-delta p99=50us` or `--min-delta rps=2000` to set your own.
Smaller changes are reported as `noise`.

Exit status: 0 without regressions, 1 with at least one, 2 when an input
cannot be read, a threshold is malformed, or the files share no runs. A
run in the baseline that is missing from the new result (a matrix row
that failed, say) also exits 1, unless `--allow-missing` is given.

## Known limitations

- The open loop paces requests with the event loop's timers, so at very
  high rates requests go out in small bursts; latency is still measured
  from each request's own intended time.
- The request timeout is a no-progress timeout per connection: it fires
  when the oldest outstanding request has seen no reply for `--timeout`.
- Python is far slower per request than `snbench`. Use `--processes` and
  compare like with like; the client and server share the machine's CPUs.
- Requests are generated from fixed templates; there is no scripting of
  request bodies or keys beyond the RESP key space.
