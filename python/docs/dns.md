# shardnet dns

An asyncio DNS toolkit on the standard library: a wire and text codec,
an authoritative server, a caching forwarder and a stub resolver, plus
the `shardnet dns` command that puts them to work.

```bash
uv run shardnet dns serve --port 5353 --zone example.com.zone --forward 192.0.2.53
uv run shardnet dns query www.example.com AAAA @127.0.0.1:5353
uv run shardnet dns check-zone example.com.zone
```

## Running a server

`shardnet dns serve` listens on UDP and TCP on the same port. Names
inside a `--zone` are answered authoritatively; other recursive
queries (RD set) go to the `--forward` upstreams when there are any;
everything else is REFUSED, so the server is never an open resolver by
accident. Give at least one zone or one upstream.

| option | default | meaning |
| --- | --- | --- |
| `--host` | `127.0.0.1` | address to listen on |
| `--port` | `53` | UDP and TCP port; `0` picks a free one |
| `--zone [ORIGIN=]FILE` | | zone file, repeatable |
| `--forward ADDR[:PORT]` | | upstream resolver (IP literal), repeatable |
| `--cache-size` | `10000` | forwarder cache entries (LRU) |
| `--min-ttl`, `--max-ttl` | `0`, `86400` | TTL bounds applied in the cache |
| `--max-negative-ttl` | `3600` | cap for cached NXDOMAIN/NODATA |
| `--upstream-timeout` | `2.0` | seconds per upstream try |
| `--randomize-case` | off | DNS 0x20 on upstream questions |
| `--udp-payload` | `1232` | largest UDP response with EDNS |
| `--rate-limit`, `--rate-burst` | off | UDP responses/s per client network |
| `--drain` | `5.0` | seconds to finish queries on shutdown |
| `--log-level` | `info` | `error`, `warn`, `info` or `debug` |

Once both sockets are bound it prints one line for scripts to wait on:

```
listening dns=5353
```

Signals:

- **SIGHUP** reloads every zone file. The new set replaces the old one
  only if all files load and validate; otherwise the server keeps
  answering from the previous data and logs why. Run
  `shardnet dns check-zone` first to see the problems yourself.
- **SIGINT / SIGTERM** stop accepting queries, let the ones being
  answered finish (up to `--drain` seconds), then exit 0. Server
  counters (queries per transport, rcodes, truncations, drops) are
  logged on the way out.

A zone file needs an origin: either `$ORIGIN` in the file (the zone's
origin is then the owner of its SOA record) or `ORIGIN=FILE` on the
command line. `$INCLUDE` paths are resolved relative to the zone file's
directory and may not leave it.

## Querying

`shardnet dns query` takes dig's argument style, in any order:

```
shardnet dns query NAME [TYPE] @SERVER[:PORT] [+tcp] [+short] [+noedns]
shardnet dns query -x 192.0.2.1 @SERVER
```

Options: `--timeout` (seconds per try, default 2) and `--tries`
(default 2). The server must be an IP literal: the tool never consults
the system resolver. Output follows dig's layout; `+short` prints only
the answer rdata. The exit status is 0 when a response arrived, whatever
its rcode, 9 when no server answered, and 2 for usage errors.

## Zone files

The reader implements RFC 1035 master files: `$ORIGIN`, `$TTL`,
`$INCLUDE file [origin]`, `@`, relative names, owner inheritance by
indentation, TTL and class inheritance (TTL and class in either
order), parentheses across lines, `;` comments, quoted strings with
`\X` and `\DDD` escapes, and BIND-style TTL units (`1h30m`, `2w`).
Records of types without a name use the RFC 3597 form
`TYPE65280 \# 3 abcdef`, which every type also accepts. Errors name the
file and the line the record starts on.

Supported types: A, AAAA, NS, CNAME, SOA, PTR, MX, TXT, SRV, CAA (and
DS or anything else as opaque data).

A zone is rejected unless it has exactly one SOA at the apex, NS
records at the apex, no CNAME next to other data, no data hidden below
a delegation other than glue, and glue for every in-zone name server of
a delegation.

## Authoritative answers

- Answers carry AA and the query's spelling of the name.
- NXDOMAIN and NODATA put the SOA in the authority section with TTL
  `min(SOA TTL, SOA MINIMUM)` so resolvers can cache them (RFC 2308).
- CNAME chains are followed within the zone, stopping at loops, after
  16 links, or when the chain leaves the zone.
- Wildcards follow RFC 4592: `*` matches only directly below the
  closest existing name, and empty non-terminals count as existing.
- Below a delegation the answer is a referral: the child's NS records
  and their glue, without AA.
- NS, MX and SRV answers get the in-zone addresses of their targets in
  the additional section.
- UDP responses are limited to 512 bytes, or to the smaller of the
  client's EDNS size and `--udp-payload`. Whole RRsets are dropped from
  the end; losing answer or authority data sets TC, losing additional
  data does not. TCP responses are never truncated.
- Malformed queries get FORMERR, opcodes other than QUERY get NOTIMP,
  EDNS versions above 0 get BADVERS, zone transfers are REFUSED, and
  messages with QR set are ignored.
- With several zones, the one with the longest matching origin answers.

TCP connections may carry many queries (RFC 7766) and are closed after
10 seconds without a complete query; at most 256 are served at once.

## Forwarding and caching

The forwarder asks upstreams in order of smoothed round-trip time; a
timeout or a SERVFAIL, REFUSED, NOTIMP or FORMERR answer moves on to
the next and pushes the failing server down the list (failed servers
are retried after a while). The list is tried twice within an overall
6 second limit; then the client gets SERVFAIL, which is cached for 5
seconds (RFC 9520). Truncated upstream answers are retried over TCP.

Spoofing resistance: every upstream query uses a fresh ID from the OS
CSPRNG and a random source port, and a response is accepted only from
the queried address with the same ID, QR set and the same question.
Anything else is ignored. `--randomize-case` adds DNS 0x20.

The cache is keyed by question, decays TTLs while serving, clamps them
to the configured bounds, caches NXDOMAIN and NODATA per RFC 2308 (only
when the SOA is present), never caches the additional section, and
evicts the least recently used entry beyond `--cache-size`. Identical
questions in flight share one upstream query.

## Library use

```python
from shardnet.dns import Server, StubResolver

resolver = StubResolver([Server("127.0.0.1", 5353)], timeout=1.0, attempts=3)
answer = await resolver.resolve("www.example.com", "AAAA")
for rdata in answer:          # typed rdata: AAAA(address=IPv6Address(...))
    print(rdata.address, answer.ttl)
```

`resolve()` follows CNAMEs and raises `NXDomainError`,
`NoAnswerError` or `ResolveError` (each carrying the response) rather
than returning an empty list; `QueryTimeoutError` means nobody answered.
`query()` returns the raw `Message`.

The codec is usable on its own: `Message.from_wire()` raises only
`WireError` for bad input (compression loops, out-of-bounds pointers,
oversized names and truncated rdata included), `ResourceRecord.from_text`
and `to_text` convert single records, and `load_zone()` returns a
validated `Zone`.

## Limits

- No DNSSEC validation or signing, zone transfers (AXFR/IXFR), dynamic
  update, NOTIFY or `$GENERATE`.
- The forwarder trusts its upstreams' answers; it is not an iterative
  resolver.
- Servers and upstreams are IP literals.
- UDP rate limiting (off by default) buckets clients by /24 (IPv4) or
  /56 (IPv6); over the limit, every second query gets an empty TC reply.
