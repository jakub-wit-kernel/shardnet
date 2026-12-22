# shardnet.http

An HTTP/1.1 and WebSocket server framework and client, written from
scratch on asyncio and the standard library. Nothing here uses
`http.server` or `http.client`.

## Command line

```
shardnet http serve [--host 127.0.0.1] [--port 8080] [--root DIR] [--listing]
                    [--workers N] [--access-log] [--drain 5s]
                    [--idle-timeout 30s] [--max-body 1MiB]
                    [--log-level info] [--log-format text|json]
```

`serve` answers:

- `GET /healthz` with `{"status": "ok", "worker": "w0", "pid": 1234}`;
- `GET /ws/echo` as a WebSocket that echoes every message back;
- every other path from the files under `--root` (404 without a root).
  `--listing` adds HTML pages for directories without `index.html`.

Responses carry an `X-Request-ID` and are compressed with gzip or
deflate when the client accepts it. `--access-log` writes one line per
request to stderr:

```
2026-12-22T14:58:27.176Z INFO  [w0] 127.0.0.1 "GET /a.txt HTTP/1.1" 200 3 0.10ms rid=1a97...
```

Once bound, the command prints one line to stdout and flushes it:

```
listening http=8080
```

With `--port 0` the kernel picks the port, which scripts read from that
line. SIGINT or SIGTERM stops accepting connections, closes idle
keep-alive connections, lets requests in flight finish for up to
`--drain`, then exits with status 0.

### Worker processes

`--workers N` runs N processes on the same port using SO_REUSEPORT; the
kernel spreads new connections across them. The first process serves
too and supervises the others: it prints the listening line once every
worker is ready, forwards SIGTERM on shutdown and kills a worker that
has not finished draining after `--drain` plus two seconds. Each worker
watches a pipe from the supervisor and drains on its own if the
supervisor dies. A worker that crashes is logged, not restarted.

## Writing a server

A handler is `async def handler(request: Request) -> Response`.
`HttpServer` implements the `shardnet.common.lifecycle.Service` protocol,
so `run_service` gives it signal handling and graceful drain:

```python
from shardnet.common.lifecycle import run_service
from shardnet.http.httpd import HttpServer, ServerConfig
from shardnet.http.message import Request, Response
from shardnet.http.middleware import access_log, chain, request_id
from shardnet.http.compress import compression
from shardnet.http.router import Router

router = Router()

@router.get("/users/{id:int}", name="user")
async def user(request: Request) -> Response:
    return Response.json({"id": request.path_params["id"]})

@router.post("/users")
async def create(request: Request) -> Response:
    data = await request.json()          # 415 / 400 on bad input
    url = router.url_for("user", id=7)
    return Response.json(data, status=201, headers=[("Location", url)])

app = chain(router, access_log(), request_id(), compression())
server = HttpServer(app, "0.0.0.0", 8080, config=ServerConfig(max_requests=500))
await run_service(server, drain=5.0, on_ready=lambda: print("ready"))
```

Raise `shardnet.http.errors.HttpError(status, detail, headers)` anywhere
in a handler to answer with that status. Any other exception becomes a
500 and is logged.

### Requests

| Attribute | Meaning |
| --- | --- |
| `method`, `target`, `version`, `headers` | the request line and fields |
| `path`, `raw_path`, `query_string` | decoded and raw path, raw query |
| `query` | `MultiDict` of query parameters |
| `host` | from the absolute-form target or the Host field |
| `cookies` | `dict` parsed from Cookie |
| `path_params`, `state` | router parameters, per-request scratch space |
| `await read()`, `text()`, `json()` | the whole body, bounded by `max_body` |
| `await form()` | `application/x-www-form-urlencoded` fields |
| `await multipart(limits)` | `MultipartForm` with `.fields` and `.files` |
| `body` | a `ByteStream` to read the body incrementally |

The body is never read unless the handler asks; unread bodies are
discarded (up to `discard_limit`) so the connection can be reused. A
client sending `Expect: 100-continue` gets the interim response only
when the handler starts reading.

### Responses

`Response(body, status=, headers=, content_type=)` plus the
constructors `Response.text`, `Response.html`, `Response.json`,
`Response.redirect` and `Response.streaming(async_iterable)`. A
streamed body is sent chunked unless the handler sets Content-Length.
`set_cookie(name, value, max_age=, path=, secure=, httponly=,
samesite=)` and `delete_cookie(name)` add Set-Cookie fields.

### Routing

Patterns are literal segments and `{name}` placeholders with optional
converters: `str` (default, one segment), `int`, `uuid` and `path` (the
rest of the path, slashes included). Literal routes win over patterns;
patterns match in registration order. The router answers 404 for
unknown paths, 405 with `Allow` for unknown methods on a known path,
serves HEAD from GET handlers and answers OPTIONS with 204 and `Allow`.

### Middleware

A middleware is `async def mw(request, call_next) -> Response`;
`chain(handler, *middleware)` runs the first one outermost. Provided:

- `request_id()`: keeps a well-formed incoming `X-Request-ID` or makes
  one, stores it in `request.state` and echoes it.
- `access_log()`: one line per request, logged when a streamed body has
  been fully sent, with its real size and duration.
- `timing()`: a `Server-Timing` header.
- `cors(allow_origins=..., allow_credentials=..., ...)`: CORS including
  preflight requests.
- `compression(min_size=512, level=6)`: gzip or deflate by
  `Accept-Encoding` q-values for text-like types, streaming included.
  Strong ETags are weakened; ranges and `no-transform` are left alone.

### Static files

`StaticFiles(root, listing=False, index_files=("index.html",),
cache_control="public, max-age=60")` is a handler. Mount it on a
`{path:path}` route or call it directly. It sends `ETag` and
`Last-Modified`, honours `If-None-Match`, `If-Modified-Since`,
`If-Match` and `If-Unmodified-Since` (304 / 412), serves single byte
ranges with 206 and `If-Range`, answers 416 for unsatisfiable ranges,
redirects directories to their slash form and refuses traversal,
hidden files and symlinks that leave the root.

### WebSocket

```python
from shardnet.http.websocket import WebSocket, websocket_route

@router.get("/chat")
@websocket_route(subprotocols=["chat.v1"], max_message=64 * 1024)
async def chat(ws: WebSocket, request: Request) -> None:
    async for message in ws:              # str or bytes
        await ws.send(message)
```

`upgrade(request, ...)` does the same without the decorator. The
implementation follows RFC 6455: masking rules, fragmentation and
interleaved control frames, UTF-8 validation (also across fragments),
close codes, ping and pong. Oversized messages close with 1009, invalid
frames with 1002, invalid text with 1007, handler crashes with 1011.
`recv()` raises `ConnectionClosedError` once closed; iteration ends
quietly on 1000, 1001 and 1005. A server drain closes open WebSockets
with 1001.

## Client

```python
from shardnet.http.agent import ClientConfig, HttpClient, connect_websocket

async with HttpClient(ClientConfig(read_timeout=10)) as client:
    response = await client.get("http://127.0.0.1:8080/healthz")
    response.raise_for_status()
    print(await response.json())

    async with await client.post(url, json={"a": 1}) as response:
        async for chunk in response.iter_bytes():
            ...

ws = await connect_websocket("ws://127.0.0.1:8080/ws/echo")
await ws.send("hi")
print(await ws.recv())
await ws.close()
```

The client keeps a pool per origin (`max_per_origin` connections,
`max_idle_per_origin` idle ones reused most recent first and expired
after `idle_timeout`), retries idempotent requests once when a reused
connection turns out to be closed, decodes gzip and deflate with an
output limit, streams request bodies from async iterables (chunked) and
follows up to `max_redirects` redirects, switching to GET for 303 and
for POST on 301/302, and dropping `Authorization` and `Cookie` when the
origin changes. Connect and read timeouts raise `TimeoutError`.

## Protocol details

The parser (`shardnet.http.parser`) is sans-IO: feed bytes, pull
events. It enforces bounded start lines, header sections, field counts,
chunk lines and bodies (`Limits`), and rejects request smuggling
patterns: both Transfer-Encoding and Content-Length, differing repeated
Content-Length values, `chunked` not last, Transfer-Encoding on
HTTP/1.0, obsolete line folding, whitespace before colons and bare LF
line endings.

Server timeouts (`ServerConfig`): `header_timeout` for a request head,
`idle_timeout` between keep-alive requests, `body_timeout` between body
reads, `write_timeout` for a slow reader. `max_requests` per connection
and `max_pipelined` bytes of pipelined input bound each connection.

## Limitations

- No TLS and no HTTP/2; the client accepts `http://` and `ws://` only.
- Single byte ranges only; multi-range requests get the whole file.
- No WebSocket extensions (permessage-deflate) and no automatic pings.
- Static file reads use blocking calls on the event loop thread in
  chunks of 64 KiB.
- Crashed `--workers` processes are not restarted.
