# Customize request handling with middleware

Middleware hooks into request handling at fixed stages: you can
rewrite requests before routes match, answer `Expect: 100-continue` or
reject uploads before reading the body, and observe responses as they
go out. Use middleware when static responses,
[handlers](responses.md#build-responses-from-the-request), and
built-in faults aren't enough.

Each middleware receives a request context and a `call_next` function
that invokes the rest of the pipeline, letting it short-circuit with
its own response or delegate and inspect the result. This responder
middleware returns `401` when a request lacks a token and forwards
everything else to the routes:

```python
--8<-- "examples/middleware_auth.py"
```

## Middleware hook points

localstub has three kinds of middleware. Each runs at a different
point in handling a request:

| Kind | Register with | Runs | Returns |
|---|---|---|---|
| Header middleware | `server.use_headers()` | After the server parses the request headers, before it reads the body | `True`, `False`, or `CloseDuringRequest` |
| Responder middleware | `server.use()` | After the server reads the whole request, before any built-in response source | `HTTPResponse` or `CloseConnection` |
| Sender middleware | `server.use_sender()` | After a response is chosen, around writing it to the client | `SendResult` |

Middleware of each kind runs as a chain in registration order: the
first middleware's `call_next()` invokes the second, and the last
middleware's `call_next()` continues with the server's built-in
handling. For responder middleware, built-in handling runs the
response sources in their fixed order (throttling, response sequence,
forwarding, routes, handler, and default response), so responder
middleware sees requests before a throttle or sequence handles them.

A middleware can be an `async def` function, a plain function, or an
object with a `__call__` method. The server awaits the result when it
is awaitable.

The server looks up its middleware for each request, so you can add
middleware partway through a test. It builds the header chain once it
has parsed a request's headers, and the responder and sender chains
once it has read the body. Middleware you add runs for the current
request only if the server hasn't built that chain yet. Responder or
sender middleware that a header middleware adds runs for the same
request. Middleware added at any later point applies from the next
request.

??? note "Exceptions raised in middleware"
    If a middleware raises an exception, the server handles it the same
    way as an exception from a handler. It closes the connection and
    logs the traceback with the message
    `Error in AsyncHTTPTestServer handler` on the
    `localstub.server.connection` logger. The connection's close event
    has the reason `error`. If the server hadn't written a response yet,
    the client gets none, and httpx raises `RemoteProtocolError`.

## Responder middleware

Responder middleware takes a `ResponderContext` and a `ResponderNext`,
and returns a `ResponseSpec`:

```python
async def middleware(
    ctx: ResponderContext, call_next: ResponderNext
) -> ResponseSpec: ...
```

`ResponderMiddleware` is the type of such a function. Use it to
annotate a variable or list that holds responder middleware.

`ResponderContext` is the same context a handler receives.
`ctx.request` is the request, `ctx.connection.client` is the client's
`(host, port)` address, and `ctx.state` is a dict for the request,
described in [Request state](#request-state).

`ResponseSpec` is the type of anything that can answer a request: an
`HTTPResponse`, a `CloseConnection`, or, when the server forwards a
request upstream, an internal object that tells it what to relay.

A responder middleware does one of the following:

- Returns an `HTTPResponse` or a `CloseConnection` without calling
  `call_next()`. Nothing later in the chain runs for that request.
- Returns `await call_next()`, the response the rest of the chain
  chose.
- Calls `call_next()` and returns a changed response.

Call `call_next()` at most once. A second call raises `RuntimeError`.

To change a response, check that it is an `HTTPResponse`, because the
chain can also return a `CloseConnection` or a forwarding instruction.
Build a new response instead of changing the one you received, since
the server reuses the same object for every request that gets a default
response. This middleware adds a header to every response:

```python
import dataclasses


async def add_header(
    ctx: ResponderContext, call_next: ResponderNext
) -> ResponseSpec:
    response = await call_next()
    if isinstance(response, HTTPResponse):
        headers = response.headers.patch_set({"X-Stub": "1"})
        return dataclasses.replace(response, headers=headers)
    return response
```

### Request rewrites

A responder middleware can change the request that the rest of the
chain sees. `ctx.clone_request()` returns a new context with the fields
you pass replaced, and `call_next(ctx=...)` hands that context to the
rest of the chain. This middleware strips a `/v2` path prefix and adds
a header, so one route answers both paths:

```python
--8<-- "examples/request_rewrite_middleware.py"
```

`clone_request()` takes these keyword arguments:

- `method` and `target` replace the method and the request target.
- `headers` is a mapping of header names to values. Each name you pass
  replaces every value of that header; headers you don't name keep
  their values. You can't remove a header this way.
- `body` replaces the body. Pass `None` to remove it; leave it out to
  keep the body as it is. A new body doesn't change the
  `Content-Length` header, so set it too if later code reads it.

Everything downstream sees the rewritten request: later middleware,
built-in response sources (including route matching), the handler,
and sender middleware. The recording doesn't change, so
`server.requests` and `server.exchanges` keep what the client sent,
as the example's final assertions check. On the rewritten request
itself, `as_received` and `wire_raw_bytes` still hold the original
request from the wire.

??? note "Rewrites and forwarding"
    When the server forwards requests to a real upstream with
    `forward_proxy=True` or `upstream_client=`, it sends the rewritten
    request and computes `Content-Length` again. The raw forwarder
    (`raw_forwarder=`) uses a rewritten method, target, and headers,
    but sends the body exactly as the client framed it. If a middleware
    changed the body or the `Content-Length` or `Transfer-Encoding`
    header, the raw forwarder answers `500` instead of forwarding. See
    [Record and modify real traffic](real-traffic.md).

### Request state

`ctx.state` is a dict that the server creates for each request. Header
middleware, responder middleware, the handler, and sender middleware
all receive the same dict for the same request, so one stage can leave
a value for a later one. The next request starts with an empty dict.
The example in [Header-phase responses](#header-phase-responses)
uses it to tell the handler that header middleware sent
`100 Continue`.

## Header middleware

Header middleware runs in the header phase: after the server has parsed
the request line and headers, and before it reads any of the body. It
takes a `HeaderContext` and a `HeaderNext`, and returns a
`HeaderDecision`:

```python
async def middleware(
    ctx: HeaderContext, call_next: HeaderNext
) -> HeaderDecision: ...
```

`HeaderMiddleware` is the type of such a function.

`ctx.headers` is an `HTTPRequestHeaders` with these fields:

- `method`, `path` (the request target as sent, including any query
  string), and `http_version`.
- `headers`, the request headers. Lookups ignore case.
- `wire_raw_bytes`, the raw bytes of the request line and headers.

`ctx.connection`, `ctx.state`, and `ctx.send` complete the context.

The decision tells the server what to do with the body:

- `True` reads the body, then handles the request as usual.
- `False` closes the connection without reading the body or sending a
  response.
- `CloseDuringRequest(after_body_bytes=..., reset=...)` reads up to
  that many body bytes, then closes the connection.

[Simulate network failures and slow servers](network-faults.md) shows
`False` and `CloseDuringRequest` in use, along with
`close_during_request()`, which builds header middleware for the
common cases.

A header middleware that delegates should return the result of
`await call_next()` unchanged, so that a fault decided later in the
chain still happens. If you need to inspect the result, compare it with
`is True`, `is False`, or `isinstance(decision, CloseDuringRequest)`.
Calling `bool()` on a `CloseDuringRequest`, including `if decision:`,
raises `TypeError`.

### Header-phase responses

`await ctx.send(response)` writes an `HTTPResponse` to the client
during the header phase. A `1xx` status other than `101` is an interim
response, such as `100 Continue`; the request then continues as usual.
Any other status is the request's final response. The server doesn't
send `100 Continue` on its own, so a client that waits for it before
sending the body only sends the body once its own wait runs out.

This header middleware answers `Expect: 100-continue` with
`100 Continue` for small uploads. For uploads whose declared
`Content-Length` is too large, it sends `413` before the server reads
the body. A client that waits for `100 Continue` never sends that
body:

```python
--8<-- "examples/expect_continue.py"
```

httpx doesn't wait for `100 Continue`; it sends the body immediately
and skips the interim response. The example uses it to show what the
server sends and records. The server records interim responses in the
exchange's `interim_responses`, not in `server.responses`.

After header middleware sends a final response, the server doesn't run
responder middleware, sender middleware, routes, or the handler for
that request. The `413` in the example is the response the client
gets, and the `store` handler never runs. What happens to the body
depends on the decision the header chain returns:

- `True` makes the server read the whole body and record it in
  `server.requests` and the exchange. The connection stays open
  unless the response or the keep-alive policy closes it. Use `True`
  for clients that send the body without waiting, as httpx does.
- `False` closes the connection without reading the body. Use it for a
  client that waits for `100 Continue` and never sends the body after
  a final response, since with `True` the server would wait for body
  bytes that never arrive.

??? note "Limits on ctx.send()"
    - A request can have one final response. A second final
      `ctx.send()` raises `RuntimeError`.
    - A response with a streamed body (`HTTPResponse.stream()` or
      `HTTPResponse.sse()`) raises `ValueError`.
    - A `101` response is final, and the server closes the connection
      once it has read the request.
    - The server's transmission strategy
      (`server.set_transmission_strategy()`) doesn't apply to these
      responses, so a throttled or faulty strategy won't slow or break
      them.

??? note "The on_headers_received callback"
    `AsyncHTTPTestServer(on_headers_received=...)` and
    `server.set_request_headers_handler()` set a single function that
    runs in the header phase before any header middleware. It receives
    the `HTTPRequestHeaders` and a `send` function of type
    `SendResponse` that works like `ctx.send`. It returns `True` to
    continue or `False` to close the connection without reading the
    body:

    ```python
    async def reject_large(
        headers: HTTPRequestHeaders, send: SendResponse
    ) -> bool:
        if int(headers.headers.get("Content-Length", "0")) > 1024:
            await send(HTTPResponse.text("Too large", status=413))
            return False
        return True
    ```

    The function can also be a plain function that returns a `bool`.
    `OnHeadersReceived` is the type of the function. Calling
    `set_request_headers_handler()` replaces the function passed to
    the constructor.

## Sender middleware

Sender middleware runs after the responder chain has chosen a
response, and wraps writing that response to the client. It takes a
`SenderContext`, the `ResponseSpec` to send, and a `SenderNext`, and
returns a `SendResult`:

```python
async def middleware(
    ctx: SenderContext, response: ResponseSpec, call_next: SenderNext
) -> SendResult: ...
```

`SenderMiddleware` is the type of such a function.

`await call_next(response)` sends the response and returns after the
server has written it. For a `CloseConnection`, it returns after the
server starts closing the connection. Pass a different `ResponseSpec`
to send that instead. `ctx.request` is the request as the responder
chain left it, with any rewrites, and `ctx.state` is the request's
state dict.

The `SendResult` describes what happened:

- `recorded` is the `RecordedHTTPResponse` the server sent, with its
  `wire_raw_bytes`. It is `None` when the server sent no response, as
  for a `CloseConnection`.
- `should_close` tells the server whether to close the connection
  after this response, for example because of a `Connection: close`
  header.
- `closed` is the connection's `ConnectionClosed` event when sending
  the response closed the connection, for example a `CloseConnection`
  or a `DropConnection` fault. Otherwise it is `None`.

This sender middleware logs the status of each response, and `None`
for a closed connection:

```python
--8<-- "examples/middleware_sender.py"
```

Sender middleware runs for every response the responder chain
produces. It doesn't run for a final response that header middleware
sent with `ctx.send()`.

??? note "Custom transmission strategies"
    A transmission strategy controls how the server writes each
    response body after the status line and headers. The default,
    `ImmediateTransmission`, writes the body at once.
    `ThrottledTransmission` and `FaultyTransmission` slow or break the
    body, as [Simulate network failures and slow servers](network-faults.md)
    shows. Set one with `server.set_transmission_strategy()`; it
    applies to every response the server writes after that.

    To write your own, subclass `TransmissionStrategy` and implement
    `write_body(writer, body)`. `writer` has `write(data)` and
    `await drain()`. Return `None` once the body is written, or
    `AbortTransmission(reset=...)` to stop and close the connection,
    which the server records with the close reason
    `response_aborted`. `TransmissionStrategy` and `Writer` aren't
    exported from `localstub`; import them from `localstub.server`.
    This strategy sends the first byte of the body, then the rest after
    a delay:

    ```python
    --8<-- "examples/middleware_custom_transmission.py"
    ```

    Subclass `TransmissionStrategy`, not `ImmediateTransmission`. The
    server writes the body itself when the strategy is an
    `ImmediateTransmission`, so an override of `write_body()` on a
    subclass never runs. A strategy doesn't apply to streamed bodies,
    to responses that header middleware sends, or to responses relayed
    by a `RawForwarder` or by the TLS proxy's forward mode.

## Related pages

- [Configure stub responses](responses.md) covers handlers, routes,
  and the order in which the server picks a response.
- [Simulate network failures and slow servers](network-faults.md) uses
  header middleware and transmission strategies to inject faults.
- [Inspect the requests your client sent](inspecting-requests.md)
  explains the recorded requests, exchanges, and interim responses.
