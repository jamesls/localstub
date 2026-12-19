# localstub request handling

When a request reaches `AsyncHTTPTestServer`, localstub checks its
configured response sources in a fixed order and returns the first
match. It also records every request, response, and connection close.
Knowing this order explains why a particular response won, why a route
didn't run, or why a request was forwarded upstream.

This example configures middleware, a response sequence, a route, and
a handler on one server. The comments show which one answers each
request, and [Response precedence](#response-precedence) explains the
order:

```python
--8<-- "examples/how_it_works_precedence.py"
```

## Server in the test process

`AsyncHTTPTestServer` is a real HTTP/1.1 server. Entering its
`async with` block binds a TCP socket on `127.0.0.1` and an OS-assigned
free port unless you pass `host` and `port`. `server.url` is the
resulting base URL, such as `http://127.0.0.1:54321/`. Your client
connects over the network stack just as it would to a production
service, so its connection pooling, timeout, and framing code all run.

The server runs on the same asyncio event loop as your test, so it can
answer requests only while the test yields at an `await`. An async
client such as `httpx.AsyncClient` yields while waiting for I/O. A
synchronous client such as requests or boto3 blocks the loop instead,
so the server never answers and the call hangs.
[Use localstub in a pytest suite](guide/test-suite-setup.md#synchronous-clients)
shows how to run a synchronous client in a worker thread.

Each client connection gets its own asyncio task. A handler that waits
on one connection doesn't hold up requests on other connections.
Requests on the same connection are handled one at a time, in the
order they arrive.

Exiting the `async with` block (or calling `await server.aclose()`)
stops the listener and closes every open connection, recording a
`shutdown` close event for any connection that wasn't already closing.
Recorded traffic remains readable after shutdown, so you can run your
assertions outside the block.

## Usage modes

localstub can sit in front of your client in four modes, built from
two classes: `AsyncHTTPTestServer` (the stub server) and
`AsyncTLSInterceptProxy` (an HTTPS proxy that decrypts client traffic).
In the table below, "upstream" means the real service the client
intended to reach.

```mermaid
flowchart LR
    subgraph direct["Stub server"]
        C1[Client] -- "GET /path" --> S1[AsyncHTTPTestServer]
    end
    subgraph httpproxy["HTTP forward proxy"]
        C2[Client] -- "GET http://host/path" --> S2[AsyncHTTPTestServer]
        S2 -. "absolute-form requests" .-> U2[(Upstream)]
    end
    subgraph intercept["TLS intercept"]
        C3[Client] -- "CONNECT host:443" --> P3[AsyncTLSInterceptProxy]
        P3 -- "decrypted HTTP" --> S3[AsyncHTTPTestServer]
    end
    subgraph forward["TLS forward"]
        C4[Client] -- "CONNECT host:443" --> P4[AsyncTLSInterceptProxy]
        P4 -- "decrypted HTTP" --> U4[(Upstream)]
    end
```

| Mode | Setup | Client setting | Upstream contacted |
|---|---|---|---|
| Stub server | `AsyncHTTPTestServer()` | Base URL or endpoint set to `server.url` | Never |
| HTTP forward proxy | `AsyncHTTPTestServer` with `forward_proxy=True`, `upstream_client=`, or `raw_forwarder=` | HTTP proxy set to `server.url` | For absolute-form requests that no earlier step answers |
| TLS intercept | `AsyncTLSInterceptProxy(server=server)` | HTTPS proxy set to `proxy.endpoint_url`, and trust in the proxy's CA | Never |
| TLS forward | `AsyncTLSInterceptProxy(default_mode="forward")` | Same as TLS intercept | For every request |

A client that uses a server as an HTTP proxy puts the full URL in the
request line, as in `GET http://api.example.com/items HTTP/1.1`. HTTP
calls this the absolute form. The server forwards only absolute-form
requests. A request with a plain path (`GET /items`) gets a stub
response even when forwarding is configured. Middleware, a throttle,
or a response sequence can answer an absolute-form request before
forwarding does, as the next section shows.

In TLS intercept mode, the proxy hands each decrypted request to the
stub server, which picks a response exactly as it does for a client
that connects directly. Requests inside the tunnel use a plain path,
so the server's forwarding settings don't apply to them.

In TLS forward mode, the proxy relays each request to the host the
client named in `CONNECT` and relays the response back. The stub
server's routes, handler, middleware, and response settings don't run.
To modify a forwarded response, pass `response_transformer` to the
proxy (or to a custom `RawForwarder` passed as `forwarder`, in which
case the proxy ignores its own `response_transformer`).

[Test HTTPS clients with the TLS proxy](guide/https.md) covers
intercept mode. [Record and modify real traffic](guide/real-traffic.md)
covers the HTTP forward proxy and TLS forward mode.

## Response precedence

For each request, the stub server asks a fixed list of response
sources in order, and the first one that produces a response wins.
Sources later in the list don't run for that request. This order
explains most surprising responses: a route that never runs has an
earlier source answering for it.

```mermaid
flowchart TD
    H{{"Header middleware<br/>use_headers()"}} -- "sends a final response" --> HW["Response sent by header middleware"]
    H -- "False or CloseDuringRequest" --> X[Close the connection]
    H -- "True, or none registered" --> M{"Responder middleware<br/>use()"}
    M -- "returns a response" --> W
    M -- "call_next()" --> T{"Throttle<br/>set_throttle()"}
    T -- "over the rate limit" --> W
    T -- "allowed, or not set" --> Q{"Response sequence<br/>set_response_sequence()"}
    Q -- "items left" --> W
    Q -- "used up, or not set" --> F{"Forwarding<br/>absolute-form request"}
    F -- "forwarding configured" --> W
    F -- "otherwise" --> R{"Route<br/>add_route()"}
    R -- "method and path match" --> W
    R -- "no match" --> D{"Handler<br/>server.handler"}
    D -- "set" --> W
    D -- "None" --> DR[Default response]
    DR --> W
    W[["Sender middleware<br/>use_sender()<br/>then write the response"]]
```

1. Header middleware, added with `server.use_headers()`, runs after
   the server reads the request headers and before it reads the body.
   It can close the connection, or send the final response itself.
   Either way, nothing below runs for that request.
2. Responder middleware, added with `server.use()`, runs next in the
   order you added it. Each middleware can return a response or pass
   the request along with `call_next()`. Because it runs before
   throttling and sequences, it sees requests they would otherwise
   handle.
3. The throttle from `set_throttle()` answers requests over the rate
   limit, with `429 Too Many Requests` and a `Retry-After` header by
   default.
4. The response sequence from `set_response_sequence()` answers with
   its next item until it runs out.
5. Forwarding sends absolute-form requests to the upstream when the
   server has `raw_forwarder`, `forward_proxy=True`, or
   `upstream_client`. If you pass `raw_forwarder` together with one
   of the others, the raw forwarder handles every proxy request.
6. A route from `add_route()` answers when its method and path match.
   A matched route's handler always produces the response; the
   request doesn't fall through to the next step.
7. The handler set with `server.handler` or the `handler` constructor
   argument answers every request that reaches it.
8. The default response answers the rest. Without configuration, it is
   `200 OK` with the JSON body `{}`.

Sender middleware, added with `server.use_sender()`, wraps writing the
chosen response, whichever step chose it. A response sent by header
middleware skips the responder steps and sender middleware.

Responder middleware, a sequence item, a route, the handler, or the
default response can return `CloseConnection` instead of a response.
The server then closes the connection without answering. Header
middleware closes the connection through its own path in step 1. See
[Simulate network failures and slow servers](guide/network-faults.md#close-instead-of-responding).

Because the first matching step wins, earlier steps affect later
counters:

- A request that middleware answers never reaches the throttle or the
  sequence, so it uses no throttle allowance and no sequence item.
- A throttled request doesn't use a sequence item.
- A response sequence answers before forwarding, so on an HTTP forward
  proxy its items replace upstream responses until it runs out.

A response sequence and a default response cancel each other, so the
order in which you set them matters; see
[Response sequences](guide/retries.md#response-sequences).

## Recorded traffic

The server records four kinds of events. An exchange is one request
paired with the response the server sent for it. Each kind of event
has a list of recent entries, the latest entry, and a method that
waits for the next one:

| Event | Type | List | Latest | Wait for the next |
|---|---|---|---|---|
| Request read | `RecordedHTTPRequest` | `server.requests` | `server.last_request` | `server.next_request(timeout=...)` |
| Response sent | `RecordedHTTPResponse` | `server.responses` | `server.last_response` | `server.next_response(timeout=...)` |
| Exchange | `RecordedExchange` | `server.exchanges` | `server.last_exchange` | `server.next_exchange(timeout=...)` |
| Connection closed | `ConnectionClosed` | `server.closed_connections` | `server.last_closed_connection` | `server.next_closed_connection(timeout=...)` |

An exchange's response is `None` if the server sent none. The
exchange also holds the connection's close event if the server decided
to close the connection during that exchange.

Every connection the server accepts ends with exactly one
`ConnectionClosed` event, whose `reason` says why it closed;
[Close reasons](guide/connections.md#close-reasons) lists them.

The server records events in this order:

1. The request, as soon as the server has read it, before any
   responder middleware, route, or handler runs. A request whose read
   stopped after its headers arrived is recorded too, with
   `body_complete` set to `False`.
2. The response and the exchange, after the server finishes writing
   the response or decides to close without one.
3. The close event, when the server finishes with the connection.

By the time your client receives a response from a handler, the
request is already in `server.requests`.

Each list keeps the most recent 256 entries by default (configurable
via `recording_buffer_size`). `AsyncTLSInterceptProxy(server=server)`
records requests, responses, and exchanges into the server's lists in
both intercept and forward modes, so assertions work the same way for
proxied traffic. Close events are recorded only in intercept mode,
where the stub server handles the connection; in forward mode,
`server.closed_connections` stays empty and `next_closed_connection()`
times out.

### Parsed request and wire bytes

A recorded request describes the same request in two forms:

- The parsed request: `method`, `target`, `headers`, and `body`. `body`
  is the payload after the server removes any chunked framing, so it
  is the same whether the client sent `Content-Length` or
  `Transfer-Encoding: chunked`. Use it to assert on what the request
  means.
- The wire bytes: `wire_raw_bytes` holds the exact bytes the server
  read for the request, including the request line, headers in the
  order and letter case the client sent them, and the body with its
  chunk sizes and trailers. Through the TLS proxy, they are the
  decrypted bytes. Use them to assert on how the client sent the
  request, such as its chunk sizes or a checksum trailer.

Both exist because a client can send the same request in different
ways, and some tests care about the difference. A test of an upload's
content asserts on `body`. A test of how the client frames a chunked
upload asserts on `wire_raw_bytes`, or on `wire_body_bytes`, the part
after the headers.
[Wire bytes](guide/inspecting-requests.md#wire-bytes) shows both for a
chunked upload.

The parsed fields come from `recorded.request` (an `HTTPRequest`). A
second attribute, `as_received`, always holds the original parsed
request from the wire. When responder middleware rewrites a request
for downstream steps, it creates a copy with an updated `request`
while leaving `as_received` and `wire_raw_bytes` unchanged. Because
the server records each request before middleware runs, `request` and
`as_received` are always equal on entries in `server.requests`.
[Request rewrites](guide/middleware.md#request-rewrites) shows a
rewrite.

A recorded response works the same way. Its `status`, `headers`, and
`body` come from the `HTTPResponse` that answered the request, and its
`wire_raw_bytes` holds the bytes the server wrote, including headers
it added, such as a `Content-Length` the response didn't set.

??? note "Recorded bodies that stop early"

    A request body in the recording can be shorter than the body the
    client meant to send:

    - The server stopped reading the request, or the client closed the
      connection partway through it. `body_complete` is then `False`.
      See
      [Incomplete requests](guide/inspecting-requests.md#incomplete-requests).
    - The server was created with `max_recorded_body_bytes`. `body`
      and `wire_raw_bytes` then stop after that many payload bytes,
      and `full_body_size` holds the size the client sent. See
      [Truncated request bodies](guide/large-bodies.md#truncated-request-bodies).

## Configuration changes during a test

The server reads its configuration on every request, so changes you
make mid-test take effect on the next request, even on already-open
connections. This covers the default response, response sequence,
throttle, routes, handler, middleware, transmission strategy, and
keep-alive policy.

The example at the top of the page relies on this: assigning `server.handler = None`
partway through makes the next request fall through to the default
response. A retry test can use the same approach to fail the first
request and then switch to a success response.

`clear_requests()` resets recorded traffic and restarts the response
sequence and throttle, but leaves the rest of the configuration in
place, as
[Reset state between tests](guide/test-suite-setup.md#reset-state-between-tests)
describes.

## Related pages

- [Configure stub responses](guide/responses.md): set default
  responses, routes, and handlers.
- [Inspect the requests your client sent](guide/inspecting-requests.md):
  assert on recorded requests, responses, and wire bytes.
- [Customize request handling with middleware](guide/middleware.md):
  add your own steps to the response order.
