# Simulate network failures and slow servers

localstub can hang up, send a TCP reset, stall, truncate, or corrupt
bytes at any point in a request or response so you can exercise client
timeouts, reset handling, and partial transfer errors. The examples
use [httpx](https://www.python-httpx.org/) and note the httpx
exception each fault triggers; other HTTP clients raise their own
exceptions for the same wire events.

## Fault points

Each fault happens at a point in the request. Pick the row that
matches the failure you want your client to handle:

| When the fault happens | Tool | What httpx raises | Close reason |
|---|---|---|---|
| [After the request headers](#close-before-the-request-body) | Header middleware returning `False` | `RemoteProtocolError` or `ReadError` | `request_read` |
| [Partway through the request body](#close-partway-through-an-upload) | `close_during_request()`, `CloseDuringRequest` | `ReadError` or another `TransportError` | `request_read` |
| [Instead of a response](#close-instead-of-responding) | `CloseConnection(reset=..., delay=...)` | `RemoteProtocolError`, `ReadError`, or `ReadTimeout` | `close_response` |
| [Before the response headers](#delay-the-response-headers) | A handler that waits | `ReadTimeout` | `client`, once the handler returns |
| [After the response headers or between body chunks](#slow-response-bodies) | `Delay`, `ThrottledTransmission` | `ReadTimeout` | `client`, once the wait ends |
| [Partway through the response body](#cut-a-response-body-short) | `DropConnection` | `RemoteProtocolError` or `ReadError` | `response_aborted` |
| [Partway through the response body, connection left open](#cut-a-response-body-short) | `TruncateBody` | `ReadTimeout` | `client`, once the client gives up |
| [In the response body bytes](#corrupt-a-response-body) | `ByteFlip` | Nothing; the body arrives with a wrong byte | None; the connection stays open |

Every connection the server accepts ends with one `ConnectionClosed`
event (read via `await server.next_closed_connection(timeout=...)` or
`server.closed_connections`). Its `reason` states why the connection
closed, and its `phase` states how far the request had progressed.
Asserting on both ensures the fault fired at the expected point.
[Test connection reuse and keep-alive](connections.md) lists every
close reason.

## Close before the request body

Header middleware runs once the server has parsed the request headers,
before it consumes any of the body. If it returns `False`, the server
closes the connection without reading the body or sending a response.
Register it with `server.use_headers()`:

```python
--8<-- "examples/faults_reject_before_body.py"
```

The server still records the request, with the headers and the body
bytes it read. For a request with a body, that means
`body_complete=False`, `body == b""`, and a close event with reason
`request_read` and phase `request_body`. For a request without a body,
such as a GET, the request is complete at its headers, so
`body_complete` is `True` and the phase is `response`.

`False` is the same as returning `CloseDuringRequest()`, described in
the next section. Use `CloseDuringRequest(reset=True)` instead to
close with a TCP reset.

A header middleware that delegates should return the result of
`call_next()` unchanged, as `close_uploads` does above.
[Header middleware](middleware.md#header-middleware) explains how to
inspect that result safely.

## Close partway through an upload

`close_during_request()` builds header middleware that lets the server
read part of the request body and then closes the connection. Use it
to test how a client handles a server that hangs up mid-upload, and
whether it retries:

```python
--8<-- "examples/close_mid_upload.py"
```

The factory's keyword arguments are:

- `after_body_bytes` (default `0`): how many body bytes the server
  reads before it closes. With `0`, it closes right after the headers.
- `reset` (default `False`): close with a TCP reset instead of an
  ordinary close.
- `times` (default `None`): how many requests to close. After that,
  requests pass to the rest of the header middleware and the server
  responds as usual. `None` closes every request. Values below 1
  raise `ValueError`.

`after_body_bytes` counts payload bytes. For a chunked upload, the
chunk size lines, framing CRLFs, and trailers don't count toward it.
The recorded request's `body` holds the payload bytes the server
read, and its `wire_raw_bytes` holds the exact bytes received up to
that point, chunk framing included. If the body is no longer than
`after_body_bytes`, the server reads it to its end, records it with
`body_complete=True`, and then closes.

To decide per request, return a `CloseDuringRequest` from your own
header middleware. It takes the same `after_body_bytes` and `reset`
arguments. `ctx.headers` holds the parsed method, path, and headers.

??? note "Uploads that send Expect: 100-continue"
    `close_during_request()` and `CloseDuringRequest` don't send
    `100 Continue`. A client that waits for `100 Continue` before it
    sends the body sends nothing, so the server waits for body bytes
    that don't arrive until the client gives up waiting. With a
    positive `after_body_bytes`, send `100 Continue` first from your
    own header middleware with `await ctx.send(HTTPResponse(status=100))`.
    [Customize request handling with middleware](middleware.md) shows
    header middleware in full. With `after_body_bytes=0`, the server
    closes right after the headers and the handshake doesn't matter.

## Close instead of responding

Return `CloseConnection()` anywhere you would return an `HTTPResponse`:
from a handler, a route, or
[responder middleware](middleware.md#responder-middleware), inside a
[response sequence](retries.md#response-sequences), or as the default
response via `set_default_response()`. The server reads the whole
request, writes nothing, and closes the connection. This example
closes the first request and answers the retry:

```python
--8<-- "examples/connection_close.py"
```

In `server.exchanges`, the exchange has `response=None` and `closed`
set to the same `ConnectionClosed` event the server publishes. The
close reason is `close_response` and the phase is `response`.
[Test retries with backoff and throttling](retries.md) covers mixing
closes with error responses in a sequence.

`CloseConnection` takes two arguments:

- `reset=True` closes with a TCP reset. httpx raises `ReadError`
  instead of `RemoteProtocolError`.
- `delay=` holds the connection open for that many seconds before
  closing. Use it to test a read timeout against a server that accepts
  a request and doesn't answer in time. A negative delay raises
  `ValueError`.

A reset:

```python
--8<-- "examples/faults_close_reset.py"
```

A delay longer than the client's read timeout:

```python
--8<-- "examples/faults_close_delay.py"
```

The server doesn't read from the connection during the delay, so it
doesn't notice the client giving up. It closes when the delay ends and
records `close_response`.

## FIN and RST closes

`CloseConnection`, `CloseDuringRequest`, `close_during_request()`, and
`DropConnection` each take a `reset` argument, because the way the
server closes decides which error the client sees.

With `reset=False`, the server closes the socket normally. The client
reads end-of-file (a TCP FIN). httpx raises `RemoteProtocolError` with
"Server disconnected without sending a response" if no response had
started, or "peer closed connection without sending complete message
body" if a body was cut short.

With `reset=True`, the server sets `SO_LINGER` to zero and aborts the
socket, so the kernel sends a TCP RST. The client's next read fails
with `ConnectionResetError`, which httpx raises as `ReadError`.

A `reset=False` close can still reach the client as a reset. If
request bytes are waiting unread in the server's receive buffer when
it closes, the kernel sends RST instead of FIN. That is the usual case
when the server closes before or during a large upload, which is why
the upload examples catch `httpx.TransportError`, the base class of
both exceptions. The close event's `reset` field records which close
the server asked for, not what the client saw.

??? note "Platform support for resets"
    Resets work on Linux and macOS. On Windows they are best effort.
    If the server can't set the socket option, it logs a warning and
    still aborts the connection, and the client may see EOF instead.

## Delay the response headers

To test a read timeout before any response bytes arrive, use an async
handler that waits on an `asyncio.Event` so the test controls when it
returns:

```python
--8<-- "examples/faults_slow_handler.py"
```

Unlike `CloseConnection(delay=...)`, the handler can send a real
response once it stops waiting. The server doesn't watch the socket
while the handler waits. If the client has already given up, the
server records the close with reason `client` after the handler
returns. A handler that never returns leaves the close unrecorded
until the server shuts down, which records it with reason `shutdown`.
Set the event before you wait for the close event.

## Slow response bodies

A transmission strategy controls how the server writes response
bodies. Set one with `server.set_transmission_strategy()`. The default,
`ImmediateTransmission()`, writes each body without pausing.

`ThrottledTransmission(chunk_size, delay)` writes the body
`chunk_size` bytes at a time and sleeps `delay` seconds between
chunks. The status line, the headers, and the first chunk go out
right away, so the client sees the response start and then stall.
Use it to test a read timeout that applies between reads, or download
progress reporting:

```python
--8<-- "examples/slow_response.py"
```

`chunk_size` must be positive, or the constructor raises
`ValueError`. There is no sleep after the last chunk. The server
doesn't read from the connection while it sleeps. When a client times
out, the server records the close with reason `client` once a later
chunk write fails. The first write after the client leaves usually
succeeds, so this can take two throttle delays or more. The example
waits for the close event with a generous timeout.

`Delay(seconds)` waits once before the body. It runs inside
`FaultyTransmission`, which applies a list of fault steps to each
body:

```python
server.set_transmission_strategy(FaultyTransmission([Delay(1.0)]))
```

The status line and headers go out before the delay. A client whose
read timeout is shorter than the delay gets the response headers and
then times out reading the body. The server doesn't read during the
delay. When the delay ends, it writes the body to a client that has
left and records the close with reason `client`.

To trickle the body after the delay, pass a base strategy:

```python
server.set_transmission_strategy(
    FaultyTransmission(
        [Delay(1.0)],
        base=ThrottledTransmission(chunk_size=1024, delay=0.1),
    )
)
```

## Cut a response body short

`DropConnection(after_bytes)` sends the status line, the headers, and
the first `after_bytes` bytes of the body, then closes the connection.
The `Content-Length` header still gives the full body length, so the
client knows the body is incomplete:

```python
--8<-- "examples/truncated_download.py"
```

The close reason is `response_aborted` and the phase is
`response_body`. Pass `reset=True` to end with a TCP reset, which
httpx reports as `ReadError`. If `after_bytes` is at least the body
length, the whole body goes out before the close.

The recorded response's `body` is the body you configured. Its
`wire_raw_bytes` holds the bytes the server wrote, ending where the
server stopped. Assert on `wire_raw_bytes` to check where the cut
happened.

`TruncateBody(keep_bytes)` also sends only the first `keep_bytes`
bytes, but it leaves the connection open:

```python
server.set_transmission_strategy(
    FaultyTransmission([TruncateBody(keep_bytes=100)])
)
```

The `Content-Length` header promises more, so the client waits for the
rest until its read timeout expires. The server goes back to reading
the connection after the truncated body, so it records reason
`client` as soon as the client closes. Use `DropConnection` when
you want the client to see the close immediately.

??? note "Fault only the first response"
    A transmission strategy applies to every response the server sends
    until you replace it. To cut short only the first download and let
    your client's retry succeed, choose the strategy in a handler. The
    server reads the strategy after the handler returns, so the
    handler's choice applies to its own response:

    ```python
    --8<-- "examples/faults_drop_once.py"
    ```

    The strategy is shared by every connection, so this works only when
    requests don't overlap.

## Corrupt a response body

`ByteFlip(offset, mask=0xFF)` XORs the byte at `offset` with `mask`
as the server writes the body. The length doesn't change and the
response completes, so only a checksum or a parse error reveals the
damage. Use it to test that your client validates a checksum header:

```python
--8<-- "examples/faults_corrupt_body.py"
```

`mask` must be between 0 and 255. If `offset` is past the end of the
body, the body goes out unchanged. As with `DropConnection`, the
recorded response's `body` is the body you configured, and its
`wire_raw_bytes` show the flipped byte.

## Fault step combinations

`FaultyTransmission` takes a list of fault steps and applies them to
each body in order. Each step sees the body the previous step
produced:

```python
server.set_transmission_strategy(
    FaultyTransmission([
        Delay(0.5),
        ByteFlip(offset=0),
        DropConnection(after_bytes=100),
    ])
)
```

Delays add up. If more than one `DropConnection` is in the list, the
first one decides where the connection drops and whether it resets.
When the list contains a `DropConnection`, the server writes the
prefix in one piece and ignores the `base` strategy.

??? note "Responses a transmission strategy doesn't affect"
    The strategy applies to responses with a fixed body, such as those
    from `HTTPResponse.json()`, `.text()`, and `.raw()`. It doesn't
    apply to:

    - Streamed responses from `HTTPResponse.stream()`. To end a stream
      early, include `AbortTransmission()` in it, as shown in
      [Stream responses and server-sent events](streaming.md).
    - Responses that header middleware sends with `ctx.send()`.
    - Responses relayed from the upstream by `raw_forwarder=` or the
      TLS proxy's forward mode. To inject the same fault steps into
      those, pass `fault_step_transformer()` as
      `RawForwarder(response_transformer=...)` or as the proxy's
      `response_transformer`, described in
      [Record and modify real traffic](real-traffic.md#inject-faults-into-real-responses).

    The strategy does apply to responses forwarded with
    `forward_proxy=True` or `upstream_client=`, because the server
    writes those like any other fixed-body response.

    `clear_requests()` doesn't reset the strategy or remove header
    middleware. If tests share a server, set
    `ImmediateTransmission()` again after a test that changes the
    strategy.

## Related pages

- [Test retries with backoff and throttling](retries.md) uses these
  faults to check that a client retries the right failures.
- [Test connection reuse and keep-alive](connections.md) covers idle
  timeouts, per-connection request limits, and the full list of close
  reasons.
- [Inspect the requests your client sent](inspecting-requests.md)
  explains `body_complete`, `wire_raw_bytes`, and the recorded
  exchanges.
