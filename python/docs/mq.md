# shardnet mq

A persistent, log-structured message broker on asyncio and the standard
library. Topics are split into partitions, each stored as an
append-only log of segment files. Producers append record batches and
consumers read them by offset, either on their own or as members of a
consumer group that shares out the partitions and remembers how far it
got. Client library, broker and the `shardnet mq` command live in
`shardnet.mq`.

```bash
uv run shardnet mq serve --port 7092 --data ./mq-data &
uv run shardnet mq topics create orders --partitions 3
printf 'alice=paid\nbob=shipped\n' | uv run shardnet mq produce orders --parse-key
uv run shardnet mq consume orders --group billing --from-beginning --max 2 --print-key
uv run shardnet mq groups describe billing
```

## Running the broker

`shardnet mq serve` takes its settings from, lowest precedence first:
built-in defaults, a TOML file (`--config`), `SHARDNET_MQ_*`
environment variables, and command-line flags.

| option | default | meaning |
| --- | --- | --- |
| `--host` | `127.0.0.1` | address to listen on |
| `--port` | `7092` | TCP port; `0` picks a free one |
| `--data` | `./mq-data` | data directory |
| `--config` | | TOML file with any of the settings below |
| `--drain` | `5.0` | seconds to let in-flight requests finish on shutdown |
| `--log-level` | `info` | `error`, `warn`, `info` or `debug` (before the command) |

Once listening it prints one line for scripts to wait on:

```
listening mq=7092
```

On SIGINT or SIGTERM it stops accepting connections and reading
requests, answers pending long-poll fetches and group joins at once,
waits up to `--drain` seconds for in-flight requests, then flushes every
log and the offset store and exits 0. A second broker pointed at the
same data directory refuses to start: the directory is locked with
`flock` on `.lock`.

### Settings

Durations accept `500ms`, `30s`, `5m`, `1h`, `7d` or plain seconds;
sizes accept `512`, `64KiB`, `1MiB`, `1GiB`. Nested settings are the
`[topic_defaults]` and `[groups]` tables in TOML, and a double
underscore in the environment (`SHARDNET_MQ_GROUPS__MAX_SIZE=64`).

Broker:

| key | default | meaning |
| --- | --- | --- |
| `host`, `port`, `data_dir` | `127.0.0.1`, `7092`, `mq-data` | as the flags |
| `max_connections` | `1024` | further connections are closed at once |
| `max_inflight` | `32` | requests one connection may have running |
| `max_frame_bytes` | `8MiB` | largest frame accepted or sent |
| `idle_timeout` | `10m` | close connections with nothing in flight for this long |
| `max_fetch_wait` | `30s` | cap on a fetch's `max_wait_ms` |
| `maintenance_interval` | `1s` | how often interval fsync and retention run |
| `max_partitions` | `1024` | partitions per topic |

Topic defaults (`[topic_defaults]`; each topic may override any of them
when it is created, and stores only its overrides, so a topic without
overrides follows later changes to the defaults):

| key | default | meaning |
| --- | --- | --- |
| `segment_bytes` | `64MiB` | roll the active segment before it grows past this |
| `segment_age` | `7d` | roll a segment this long after its first append (`none`: never) |
| `retention_bytes` | `none` | delete old segments while the log stays at least this big |
| `retention_age` | `7d` | delete segments whose newest record is older (`none`: keep) |
| `index_interval_bytes` | `4KiB` | log bytes between sparse index entries |
| `max_batch_bytes` | `1MiB` | largest record batch accepted |
| `fsync` | `interval` | `always`, `interval` or `never` (see Durability) |
| `fsync_interval` | `1s` | flush period for `interval` |

`max_batch_bytes` may not exceed `segment_bytes`, nor `max_frame_bytes`
minus 1 KiB, so that every accepted batch can be fetched in one frame;
topic creation rejects overrides that break either rule.

Groups (`[groups]`):

| key | default | meaning |
| --- | --- | --- |
| `min_session_timeout`, `max_session_timeout` | `1s`, `5m` | allowed member session timeouts |
| `initial_rebalance_delay` | `0s` | hold an empty group's first rebalance so members starting together share a generation |
| `max_size` | `256` | members per group |
| `check_interval` | `100ms` | how often session and rebalance deadlines are checked |
| `offsets_fsync` | `true` | fsync the offset store on every commit |
| `offsets_compact_entries` | `10000` | compact the offset store past this many entries (and more dead than live) |

## Command line

Client commands find the broker through `--bootstrap HOST:PORT`, or
`$SHARDNET_MQ_BOOTSTRAP`, or `127.0.0.1:7092`. They exit 0 on success,
1 when the broker reports an error (printed as `shardnet mq: CODE:
message`) and 2 for invalid arguments.

```
shardnet mq topics create NAME [--partitions N] [--config KEY=VALUE ...]
shardnet mq topics list
shardnet mq topics delete NAME
shardnet mq produce TOPIC [--parse-key] [--separator SEP] [--partition P]
                          [--acks 0|1|all] [--header KEY=VALUE ...] [--linger-ms MS]
shardnet mq consume TOPIC [--group G] [--from-beginning] [--max N] [--timeout S]
                          [--print-key] [--print-headers] [--separator SEP]
shardnet mq groups list
shardnet mq groups describe GROUP
shardnet mq groups delete GROUP
```

- `topics list` prints each partition's start and end offsets, size on
  disk and segment count, plus the topic's overrides.
- `produce` sends every stdin line as one record. With `--parse-key`
  the text before the first separator (default `=`) is the key; lines
  without it have no key. `--header` adds the same header to every
  record. It prints `produced N record(s)` to stderr and exits 1 if any
  record failed.
- `consume` prints one value per line, prefixed by `KEY=` with
  `--print-key` and by `K=V,K=V` and a tab with `--print-headers`. It
  stops after `--max` records, after `--timeout` seconds without one, or
  on a signal. Without `--group` it reads every partition from the end
  (or the start with `--from-beginning`); with `--group` it joins the
  group, starts at the committed offsets and commits on exit.
- `groups describe` shows state, generation, protocol and members, and
  per partition the committed offset, log end, lag and owning member.
  `groups delete` removes an empty group and its offsets (a group with
  members answers `GROUP_NOT_EMPTY`).

## Library use

```python
import asyncio

from shardnet.mq import Admin, Consumer, Producer


async def main() -> None:
    bootstrap = "127.0.0.1:7092"
    async with Admin(bootstrap) as admin:
        await admin.create_topic("orders", 3, {"retention_age": "1d"})

    async with Producer(bootstrap, acks=-1, linger_ms=5) as producer:
        meta = await producer.send_and_wait("orders", b"paid", key=b"alice")
        print(meta.partition, meta.offset)
        # send() returns a future at once; many sends share a batch.
        futures = [await producer.send("orders", b"%d" % i) for i in range(100)]
        await asyncio.gather(*futures)

    async with Consumer(
        bootstrap, group_id="billing", auto_offset_reset="earliest"
    ) as consumer:
        consumer.subscribe(["orders"], on_revoke=lambda parts: print("lost", parts))
        while True:
            for record in await consumer.poll(timeout_ms=1000):
                print(record.partition, record.offset, record.key, record.value)


asyncio.run(main())
```

**Producer.** `send()` picks a partition (an explicit one, else
`murmur2(key) % partitions` for keyed records, else round-robin) and
queues the record; a sender task per partition sends a batch when it
reaches `max_batch_bytes` or has waited `linger_ms`. Queued bytes are
capped by `max_buffered_bytes`: past that `send()` waits, which pushes
back on a producer that outruns the broker. Retriable errors are
retried `retries` times with exponential backoff from
`retry_backoff_ms`. `acks` is 0 (no response; offsets come back as
-1), 1 (appended) or -1 (appended and on stable storage). `flush()`
waits for everything queued; `close()` flushes, then stops.

**Consumer.** `assign()` reads fixed partitions; `subscribe()` joins
`group_id`, and the group decides. `poll()` returns up to
`max_records` records, waiting up to `timeout_ms`; records of different
partitions are interleaved so a busy one cannot starve the others, and
records of one partition are in offset order. The position of a
partition moves only past records `poll()` returned. A partition
without a position starts at the group's committed offset, else per
`auto_offset_reset` (`earliest`, `latest`, or `none` to raise), and the
same rule recovers from `OFFSET_OUT_OF_RANGE` after retention. Also:
`seek()`, `seek_to_beginning()`, `seek_to_end()`,
`seek_to_timestamp()`, `pause()` / `resume()`, `commit()` (current
positions or explicit offsets), `committed()`. With
`enable_auto_commit` positions are committed every
`auto_commit_interval_ms`, before a rebalance and on `close()`, which
also leaves the group.

**Admin.** `create_topic(s)`, `delete_topic`, `list_topics`,
`partition_count`, `list_offsets` (earliest, latest or by timestamp),
`list_groups`, `describe_group`, `committed_offsets`, `delete_group`.

**Broker.** `Broker(BrokerConfig(...))` with `await broker.start()` and
`await broker.stop(drain=...)` embeds the broker in another program;
`broker.port` is the bound port.

Errors are raised as `MQError` with an `ErrorCode`; `NETWORK_ERROR`
means the connection was lost, and the client reconnects on the next
request.

## Consumer groups

A group's coordinator runs a state machine per group:

```
Empty -> PreparingRebalance -> CompletingRebalance -> Stable
```

Any join, leave or expired session moves the group back to
PreparingRebalance. Members find out through their next heartbeat
(`REBALANCE_IN_PROGRESS`) and rejoin; the join completes when every
member has rejoined or the rebalance timeout has passed (members that
did not rejoin are dropped). Completion increments the generation,
picks the first assignor in the leader's preference list that every
member supports, and hands the member list to the leader. The leader
computes the assignment and returns it with SyncGroup, which then
answers every member with its share.

Assignors run in the client, and the broker only forwards their output:

- `range`: per topic, contiguous ranges of partitions; the first
  `partitions % members` members get one more. Members line up across
  co-partitioned topics.
- `roundrobin`: all subscribed partitions dealt in turn, balancing the
  totals across topics.

Rebalances are eager: every member gives up all of its partitions
(after `on_revoke`, and after an auto-commit) before rejoining, then
gets its new set with `on_assign`. A member that stops heartbeating for
`session_timeout_ms` is removed. Commits carry the member's
generation; a commit from an older generation is refused with
`ILLEGAL_GENERATION`, so a member that was paused and replaced cannot
overwrite its successor's progress. Commits are also refused while the
group is waiting for SyncGroup. A consumer without membership can
commit (generation -1, empty member id) only while the group has no
members.

Committed offsets are kept in `offsets/offsets.log`, a CRC-framed
append-only file replayed on start (a torn tail is cut off) and
compacted by rewriting the live entries once dead ones outnumber them.

## Storage

```
mq-data/
  .lock
  offsets/offsets.log
  topics/<topic>/topic.json                 partition count and overrides
  topics/<topic>/<partition>/00000000000000000000.log
  topics/<topic>/<partition>/00000000000000000000.index
  topics/<topic>/<partition>/00000000000000004711.log  ...
```

Each partition is a list of segments, each named after the first
offset it may hold. Only the last (active) segment is appended to; it
is rolled when the next batch would take it past `segment_bytes`, or
once it is `segment_age` old by the broker's clock (record timestamps
come from producers and are not trusted for this).

The `.index` file is sparse: one 8-byte entry (`uint32` offset relative
to the segment base, `uint32` file position) roughly every
`index_interval_bytes`. A read binary-searches it and scans forward at
most one interval. An index that fails validation is rebuilt from the
log.

Retention runs every `maintenance_interval` and deletes whole segments
from the front, never the active one: by size while the log stays at
least `retention_bytes` without the oldest segment, and by age once a
segment's newest record timestamp is older than `retention_age`. The
log start offset moves to the first remaining segment.

### Durability

- `always`: every append is fsynced (in a worker thread) before the
  produce is answered, and the high watermark (what consumers can see)
  only moves past data that has been fsynced.
- `interval`: appends are visible at once, and flushed every
  `fsync_interval`.
- `never`: the operating system decides; flushed on a clean shutdown.

`acks=-1` forces an fsync of its own append under any policy.

### Recovery

On start each partition walks its segments' batch headers. The active
segment, and any closed segment that does not parse to its end, has
every batch CRC checked; the file is cut at the first torn or corrupt
batch and its index is rebuilt. A crash therefore loses at most the
batches that were not completely written (with `always`, none that
were acknowledged). Topic metadata is written to a temporary file,
fsynced and renamed, and a topic deleted halfway (renamed to
`.deleting-*`) is removed on the next start.

## Wire protocol

All integers are big-endian. Every request and response is one frame:

| offset | size | field | |
| --- | --- | --- | --- |
| 0 | 2 | magic | `0x534E` ("SN") |
| 2 | 1 | version | frame format, `1` |
| 3 | 1 | flags | bit 0 response, bit 1 error response; other bits must be 0 |
| 4 | 2 | api_key | see the API table |
| 6 | 2 | api_version | version of the payload schema |
| 8 | 4 | request_id | chosen by the client, echoed in the response |
| 12 | 4 | length | payload bytes |
| 16 | 4 | crc32 | zlib CRC-32 of the payload |
| 20 | n | payload | the request or response body |

A frame with a bad magic, version, flags, CRC or a length above
`max_frame_bytes` is a protocol error: the broker closes the
connection. Requests on one connection may be pipelined, and responses
come back in completion order, matched by `request_id`. A request with
an unknown API or version, or a body that does not decode, gets a
response frame with the error flag set and an error body (`int16`
code, nullable string message).

Body encoding: `int8/16/32/64`; strings are UTF-8 with an `int16`
length (`-1` is null); bytes have an `int32` length (`-1` is null);
arrays an `int32` count (`-1` is null where allowed). Fields are
encoded in declaration order. A field added in a later version is
simply absent from older versions.

### APIs

Clients start with `API_VERSIONS` and then use, per API, the highest
version both sides support.

| key | API | versions | request → response |
| --- | --- | --- | --- |
| 0 | API_VERSIONS | 0 | → error, [api_key, min, max] |
| 1 | METADATA | 0 | [topic] or null for all → host, port, [error, name, partitions] |
| 2 | CREATE_TOPICS | 0 | [name, partitions, [key, value]] → [name, error, message] |
| 3 | DELETE_TOPICS | 0 | [name] → [name, error, message] |
| 4 | LIST_TOPICS | 0 | → [name, [partition, start, end, hw, size, segments], [key, value]] |
| 5 | PRODUCE | 0 | acks, timeout_ms, [topic, [partition, records]] → [topic, [partition, error, base_offset, log_start]] |
| 6 | FETCH | 0-1 | max_wait_ms, min_bytes, max_bytes, [topic, [partition, offset, max_bytes]] → [topic, [partition, error, hw, log_start (v1), records]] |
| 7 | LIST_OFFSETS | 0 | [topic, [partition, timestamp]] → [topic, [partition, error, offset]] |
| 8 | JOIN_GROUP | 0-1 | group, session_timeout_ms, member_id, client_id, protocol_type, [name, metadata], rebalance_timeout_ms (v1) → error, generation, protocol, leader, member_id, [member_id, metadata] |
| 9 | SYNC_GROUP | 0 | group, generation, member_id, [member_id, assignment] → error, assignment |
| 10 | HEARTBEAT | 0 | group, generation, member_id → error |
| 11 | LEAVE_GROUP | 0 | group, member_id → error |
| 12 | OFFSET_COMMIT | 0 | group, generation, member_id, [topic, [partition, offset, metadata]] → [topic, [partition, error]] |
| 13 | OFFSET_FETCH | 0 | group, [topic, [partition]] or null for all → error, [topic, [partition, offset, metadata, error]] |
| 14 | DESCRIBE_GROUPS | 0 | [group] → [error, group, state, generation, protocol_type, protocol, leader, [member_id, client_id, host, metadata, assignment]] |
| 15 | LIST_GROUPS | 0 | → error, [group, state, protocol_type] |
| 16 | DELETE_GROUPS | 0 | [group] → [group, error] |

Notes:

- PRODUCE with `acks=0` gets no response at all. With `acks=-1` the
  response waits for fsync. A partition's batches are validated (CRC,
  size, format) before any is appended, so a partition is appended
  whole or not at all.
- FETCH long-polls until `min_bytes` are available or `max_wait_ms`
  passes (capped by `max_fetch_wait`). Records are returned as whole
  batches starting at or before the requested offset; the first batch
  is returned even if it exceeds the byte limits, so a consumer always
  makes progress. A request for an offset outside
  `[log_start, high watermark]` fails with `OFFSET_OUT_OF_RANGE`, and
  version 1 reports `log_start` so the client can reset.
- LIST_OFFSETS timestamps: `-2` earliest, `-1` latest (the high
  watermark), else the first offset whose record timestamp is at least
  the given milliseconds.
- JOIN_GROUP version 0 uses the session timeout as the rebalance
  timeout.
- The consumer protocol (`protocol_type` `consumer`) encodes a
  subscription as `int16 version, [topic], bytes user_data` and an
  assignment as `int16 version, [topic, [partition]], bytes user_data`.

### Record batches

Batches are stored on disk exactly as they travel on the wire, apart
from the base offset, which the broker assigns:

| offset | size | field |
| --- | --- | --- |
| 0 | 8 | base_offset |
| 8 | 4 | batch_length (bytes after this field) |
| 12 | 4 | crc (CRC-32 of every byte after this field) |
| 16 | 1 | format (`1`) |
| 17 | 1 | attributes (`0`) |
| 18 | 4 | last_offset_delta |
| 22 | 8 | first_timestamp (ms) |
| 30 | 8 | max_timestamp (ms) |
| 38 | 4 | record_count |
| 42 | | records |

The base offset sits outside the CRC so assigning it needs no new
checksum. Each record is a zigzag varint length, `int8` attributes,
varint timestamp delta, varint offset delta, varint key length (`-1`
null) and key, varint value length (`-1` null) and value, varint header
count, then per header a varint key length with a UTF-8 key and a
varint value length (`-1` null) with the value.

### Error codes

| code | name | retriable |
| --- | --- | --- |
| 0 | NONE | |
| 1 | UNKNOWN_SERVER_ERROR | |
| 2 | CORRUPT_MESSAGE | yes |
| 3 | UNKNOWN_TOPIC_OR_PARTITION | yes |
| 4 | OFFSET_OUT_OF_RANGE | |
| 5 | MESSAGE_TOO_LARGE | |
| 6 | INVALID_REQUEST | |
| 7 | UNSUPPORTED_VERSION | |
| 8 | REQUEST_TIMED_OUT | yes |
| 9 | TOPIC_ALREADY_EXISTS | |
| 10 | INVALID_TOPIC | |
| 11 | INVALID_PARTITIONS | |
| 12 | INVALID_CONFIG | |
| 13 | STORAGE_ERROR | |
| 14 | BROKER_SHUTTING_DOWN | yes |
| 20 | INVALID_GROUP_ID | |
| 21 | UNKNOWN_MEMBER_ID | |
| 22 | ILLEGAL_GENERATION | |
| 23 | REBALANCE_IN_PROGRESS | |
| 24 | INVALID_SESSION_TIMEOUT | |
| 25 | INCONSISTENT_GROUP_PROTOCOL | |
| 26 | GROUP_MAX_SIZE_REACHED | |
| 27 | GROUP_ID_NOT_FOUND | |
| 28 | GROUP_NOT_EMPTY | |
| 40 | NETWORK_ERROR (client side only) | yes |

The group errors 21 to 23 tell a consumer to rejoin rather than retry.

## Limits

- One broker, no replication: durability is that of the local disk,
  and the broker is a single point of failure.
- Delivery is at least once. A produce retried after a lost response can
  append the record twice, and a consumer that dies between processing
  and committing reads the records again.
- Rebalances are eager (stop the world): the whole group pauses while
  one runs, and `poll()` can block up to the rebalance timeout while a
  slow member rejoins.
- With `fsync = "always"` each produce request is fsynced on its own;
  concurrent producers are not batched into one fsync.
- Age-based retention uses record timestamps, which producers set; a
  producer with a clock far in the future keeps its segments alive.
- No compression, no compacted topics, no transactions, no
  authentication or TLS; bind to a trusted network.
- A topic's partition count is fixed at creation.
