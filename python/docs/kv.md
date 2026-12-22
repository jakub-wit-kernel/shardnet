# shardnet kv

`shardnet kv` is an in-memory key-value server that speaks the Redis
wire protocol (RESP2 and RESP3). Existing Redis clients and `redis-cli`
work against it for the commands listed below. It runs as a single
asyncio event loop: every command executes atomically, start to finish,
before the next one begins.

It also ships an asyncio client library (`shardnet.kv.client`) and a
`redis-cli` style command-line client.

## Quick start

```console
$ shardnet kv serve --port 6380 --dir /var/lib/kv --appendonly
listening kv=6380

$ shardnet kv cli -p 6380 SET greeting hello
OK
$ shardnet kv cli -p 6380 --no-raw LRANGE queue 0 -1
1) "job-1"
2) "job-2"
$ shardnet kv cli -p 6380
127.0.0.1:6380> HSET user:1 name ada
(integer) 1
127.0.0.1:6380> SELECT 2
OK
127.0.0.1:6380[2]> quit
```

`serve` prints `listening kv=<port>` once it accepts connections (with
`--port 0` the OS picks the port), runs until SIGINT, SIGTERM or the
SHUTDOWN command, lets connected clients finish, syncs the append-only
file and exits 0.

`cli` runs one command when given one; otherwise it reads commands from
stdin, showing a prompt when stdin is a terminal. Arguments use
redis-cli quoting (`"a b\n"`, `'single'`, `"\x00"`). Replies are formatted
for humans on a terminal and printed raw when piped (`--raw`/`--no-raw`
force either); text reports such as INFO and CLIENT LIST are always
printed as is. Options: `-h HOST`, `-p PORT`, `-a PASSWORD`, `-n DB`,
`--resp3`, `--timeout SECONDS`. SUBSCRIBE and PSUBSCRIBE print messages
until Ctrl-C. The exit status is 1 if the command failed.

## Configuration

Settings come from, lowest precedence first: built-in defaults, a TOML
file (`--config`), `SHARDNET_KV_<NAME>` environment variables, and
flags. File and environment names are the setting names below with
dashes replaced by underscores (`maxmemory_policy = "allkeys-lru"`,
`SHARDNET_KV_MAXMEMORY=1GiB`). Sizes in files, variables and flags use
the shardnet syntax (`64KiB`, `1.5MB`, `1GiB`); durations accept `30s`,
`5m`. Flags: `--host --port --config --dir --appendonly --maxmemory
--maxmemory-policy --requirepass --drain`.

CONFIG GET and CONFIG SET use the names in the first column. CONFIG SET
takes sizes in Redis's notation, where `1k` is 1000 bytes and `1kb`
1024, so `CONFIG SET maxmemory 100mb` means what it means to Redis. A
multi-parameter CONFIG SET is all or nothing.

| Setting | Default | Meaning |
| --- | --- | --- |
| `bind` (`host`) | `127.0.0.1` | Listen address. Startup only. |
| `port` | `6379` | Listen port; 0 picks one. Startup only. |
| `databases` | `16` | Number of databases for SELECT. Startup only. |
| `requirepass` | empty | Password for AUTH/HELLO; empty disables auth. |
| `hz` | `10` | Cron frequency: active expiry, timeouts, fsync. |
| `maxclients` | `10000` | Further connections get `-ERR max number of clients reached`. |
| `active-expire-effort` | `1` | 1 to 10: CPU spent reclaiming expired keys. |
| `maxmemory` | `0` | Dataset size limit (estimate); 0 is unlimited. |
| `maxmemory-policy` | `noeviction` | See [Memory limit](#memory-limit). |
| `maxmemory-samples` | `5` | Keys sampled per eviction round. |
| `timeout` | `0` | Close clients idle this long (seconds); 0 disables. |
| `proto-max-bulk-len` | `512MiB` | Largest bulk string a client may send. |
| `client-query-buffer-limit` | `1GiB` | Unexecuted request bytes before a client is dropped. |
| `client-output-buffer-limit` | `normal 0 0 0 pubsub 32mb 8mb 60` | Per class: hard limit, soft limit, soft seconds. |
| `dir` | `.` | Directory for the snapshot and AOF; created if missing. Startup only. |
| `dbfilename` | `dump.snkv` | Snapshot file name. |
| `save` | empty | `"<seconds> <changes> ..."`: BGSAVE once that many changes are that old. |
| `appendonly` | `no` | Log writes to the append-only file. |
| `appendfilename` | `appendonly.aof` | AOF file name. Startup only. |
| `appendfsync` | `everysec` | `always`, `everysec` or `no`. |
| `aof-load-truncated` | `yes` | Load an AOF whose last command is incomplete. |
| `auto-aof-rewrite-percentage` | `100` | Rewrite when the AOF grew this much; 0 disables. |
| `auto-aof-rewrite-min-size` | `64MiB` | ... but only once it is at least this big. |

## Commands

148 commands, with Redis's argument validation and error messages:

- **Strings:** APPEND DECR DECRBY GET GETDEL GETEX GETRANGE GETSET INCR
  INCRBY INCRBYFLOAT MGET MSET MSETNX PSETEX SET (EX PX EXAT PXAT NX XX
  KEEPTTL GET) SETEX SETNX SETRANGE STRLEN
- **Keys:** COPY DBSIZE DEL EXISTS EXPIRE EXPIREAT PEXPIRE PEXPIREAT (NX XX
  GT LT) EXPIRETIME PEXPIRETIME FLUSHALL FLUSHDB KEYS MOVE PERSIST PTTL
  RANDOMKEY RENAME RENAMENX SCAN (MATCH COUNT TYPE) SWAPDB TOUCH TTL TYPE
  UNLINK
- **Lists:** LINDEX LINSERT LLEN LMOVE LPOP LPOS LPUSH LPUSHX LRANGE LREM
  LSET LTRIM RPOP RPOPLPUSH RPUSH RPUSHX, and the blocking BLPOP BRPOP
  BLMOVE BRPOPLPUSH
- **Hashes:** HDEL HEXISTS HGET HGETALL HINCRBY HINCRBYFLOAT HKEYS HLEN
  HMGET HMSET HSCAN HSET HSETNX HSTRLEN HVALS
- **Sets:** SADD SCARD SDIFF SDIFFSTORE SINTER SINTERSTORE SISMEMBER
  SMEMBERS SMISMEMBER SMOVE SPOP SRANDMEMBER SREM SSCAN SUNION SUNIONSTORE
- **Sorted sets:** ZADD (NX XX GT LT CH INCR) ZCARD ZCOUNT ZINCRBY
  ZLEXCOUNT ZMSCORE ZPOPMAX ZPOPMIN ZRANGE (BYSCORE BYLEX REV LIMIT
  WITHSCORES) ZRANGEBYLEX ZRANGEBYSCORE ZRANK ZREM ZREMRANGEBYLEX
  ZREMRANGEBYRANK ZREMRANGEBYSCORE ZREVRANGE ZREVRANGEBYLEX
  ZREVRANGEBYSCORE ZREVRANK ZSCAN ZSCORE
- **Pub/sub:** PSUBSCRIBE PUBLISH PUBSUB (CHANNELS NUMSUB NUMPAT)
  PUNSUBSCRIBE SUBSCRIBE UNSUBSCRIBE
- **Transactions:** DISCARD EXEC MULTI UNWATCH WATCH
- **Connection:** AUTH ECHO HELLO PING QUIT RESET SELECT, CLIENT (ID
  GETNAME SETNAME INFO LIST KILL)
- **Server:** COMMAND (COUNT INFO LIST DOCS) CONFIG (GET SET RESETSTAT)
  INFO MEMORY USAGE OBJECT (ENCODING IDLETIME REFCOUNT) SHUTDOWN TIME
- **Persistence:** BGREWRITEAOF BGSAVE LASTSAVE SAVE

Hashes, sets and sorted-set members live in incrementally rehashed
tables, so HSCAN, SSCAN and ZSCAN give the same guarantee as SCAN: every
element present for the whole scan is returned at least once, however
the table grows or shrinks in between. Sorted sets keep order in a skip
list with rank spans, so ranks and index ranges are O(log n).

## Protocol

Clients start in RESP2; `HELLO 3` switches a connection to RESP3, where
maps, sets, doubles, booleans and verbatim strings have their own types
and pub/sub messages arrive as pushes. Inline commands (`PING` typed into
telnet) are accepted. Requests are limited by `proto-max-bulk-len`, 4M
arguments per command, 64 KiB per inline line and nesting depth 32; an
unauthenticated client may only send small commands (16 KiB arguments,
10 per command). A malformed request gets `-ERR Protocol error: ...` and
the connection is closed.

Replies are written once per batch of pipelined requests. When a client
stops reading, the server stops reading its requests until the replies
drain, so no client can make the server buffer unbounded output.

## Expiry

Keys with a TTL expire lazily, on access, and actively: `hz` times a
second the cron samples 20 keys with a TTL per database, deletes the
expired ones and repeats while more than 10% of a sample was expired,
within a time budget of 25% of the cron period (more with higher
`active-expire-effort`). Every expiry is logged as a DEL, so the AOF
never depends on when it is replayed.

## Memory limit

`used_memory` is an estimate of the dataset, not the process size:
each key's size is estimated from its type and up to five sampled
elements, and kept up to date as keys change. MEMORY USAGE reports the
same per-key figure. When it passes `maxmemory`, every command first
evicts keys per policy; if nothing more can be evicted, commands that
may grow the dataset fail with `-OOM`.

| Policy | Evicts |
| --- | --- |
| `noeviction` | nothing; writes fail with -OOM |
| `allkeys-lru` | the least recently used key |
| `volatile-lru` | the least recently used key with a TTL |
| `allkeys-random` | a random key |
| `volatile-random` | a random key with a TTL |
| `volatile-ttl` | the key with a TTL that expires soonest |

LRU is approximate, as in Redis: each round samples `maxmemory-samples`
keys per database into a 16-entry pool of the best candidates seen so
far, and evicts the best one. Evictions are logged as DELs.

## Pub/sub and slow clients

A subscribed RESP2 client may only send (P)SUBSCRIBE, (P)UNSUBSCRIBE,
PING, QUIT and RESET. Messages are queued to the subscriber's
connection; once its unsent output passes the `pubsub` hard limit, or
stays over the soft limit for the configured seconds, the server
disconnects it, as Redis does. INFO counts these disconnections.

## Transactions

MULTI queues commands; a command that cannot be queued (unknown, wrong
arity) makes EXEC fail with `-EXECABORT`. WATCHed keys abort EXEC (a
null reply) if they changed, expired or were flushed or swapped since
WATCH. Blocking commands inside MULTI behave like their non-blocking
forms. A transaction is written to the AOF as MULTI ... EXEC.

## Persistence

### Snapshots

SAVE writes a snapshot in the foreground; BGSAVE writes one while the
server keeps serving. A background save is a consistent point in time
without `fork`: it records the key set when it starts and serializes a
few hundred keys per event-loop turn, and any key about to change before
the save reached it is serialized first. Disk writes run in a worker
thread with one chunk in flight. With `save` points configured the cron
starts BGSAVE automatically, and the server saves once more at shutdown.
LASTSAVE reports the Unix time of the last successful save.

The file format (version 1) is:

```
file    := "SNKV" version:u8 record* 0xFF crc32:u32
record  := 0xFA name:str value:str            aux field (ignored if unknown)
         | 0xFE db:varint                     select database
         | 0xFD unix_ms:i64 entry             entry with an expiry
         | entry
entry   := type:u8 key:str payload
payload := str                                 type 0: string
         | n:varint str*n                      type 1: list
         | n:varint (field:str value:str)*n    type 2: hash
         | n:varint str*n                      type 3: set
         | n:varint (member:str score:f64)*n   type 4: sorted set
str     := length:varint bytes
```

Integers are big-endian, `varint` is unsigned LEB128, `f64` an IEEE
double and the CRC-32 (zlib polynomial) covers every byte before it. A
snapshot is written to `temp-<pid>-<name>`, fsynced and renamed into
place, then the directory is fsynced. Loading checks the CRC before
touching the dataset and skips keys that expired in the meantime.

### Append-only file

With `appendonly yes` every write is logged in request format (it can
be replayed with `redis-cli --pipe`) in a deterministic form: relative
TTLs become absolute PXAT/PEXPIREAT, random or blocking pops become the
pop that happened, and SELECT is written when the database changes. The
log is written before any reply to the batch that caused it is sent;
`appendfsync` then decides when it is fsynced: after each batch, once a
second from a worker thread, or never. If a write fails, write commands
get `-MISCONF` until a retry succeeds.

BGREWRITEAOF compacts the log: a point-in-time walk writes the shortest
commands that recreate each key into a temporary file while writes keep
going to the old AOF and into a rewrite buffer (capped at 64 MiB, beyond
which the rewrite is abandoned). The buffer is then appended and the
new file renamed over the old one. The cron starts a rewrite once the
AOF has grown `auto-aof-rewrite-percentage` beyond its size after the
last rewrite. `CONFIG SET appendonly yes` creates the AOF through a
rewrite; `no` stops logging.

At startup an existing AOF is replayed in preference to the snapshot.
If the AOF is enabled but missing, the snapshot is loaded and a new AOF
written from it. A crash can leave an incomplete command, or a MULTI
without EXEC, at the end of the AOF; with `aof-load-truncated` the file
is cut back to the last complete command and the server starts,
otherwise it refuses to. Damage anywhere else stops the server from
starting.

## Client library

```python
from shardnet.kv.client import KVClient

async with await KVClient.connect("127.0.0.1", 6380, protocol=3) as kv:
    await kv.execute("SET", "k", "v", "EX", 60)
    value = await kv.execute("GET", "k")             # b"v"
    replies = await kv.pipeline().add("INCR", "n").add("GET", "n").execute()

    async with await kv.pubsub() as ps:              # its own connection
        await ps.subscribe("news")
        async for message in ps:                     # Message(channel, data, pattern)
            print(message.data)
```

Error replies raise `ReplyError` (its `code` is `ERR`, `WRONGTYPE`, ...);
in `execute_many` and pipelines they are returned in place unless
`raise_on_error=True`. Concurrent `execute` calls on one client are
pipelined automatically. A `command_timeout` that fires closes the
connection, since a late reply would be taken for the next command's.
PubSub queues at most `max_queue` messages; a consumer that falls
behind stops reading the socket, and the server's output limit decides
when it is too slow.

## Introspection

INFO has the sections `server`, `clients`, `memory`, `persistence`,
`stats`, `replication`, `cpu`, `commandstats` (only with `all`) and
`keyspace`, with Redis's field names where the concept exists. CLIENT
LIST, COMMAND INFO and OBJECT ENCODING report this server's own facts,
for example `hashtable` for every hash, as there are no compact
encodings.

## Limitations

- Single-threaded by design; there is no replication, cluster mode,
  scripting (EVAL), ACL users beyond `default`, streams, HyperLogLog,
  geo, bitmap or LFU commands.
- `maxmemory` bounds the estimated dataset, not the process; Python's
  per-object overhead means the process is several times larger.
- The snapshot format is this project's own; it cannot read or write
  Redis RDB files.
- KEYS, FLUSHALL, SMEMBERS of huge sets and similar O(n) commands block
  the server for their duration, as in Redis.
- `dir`, `appendfilename`, `bind`, `port` and `databases` cannot be
  changed with CONFIG SET.
