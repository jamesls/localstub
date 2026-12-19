# Troubleshooting

Use the entries below to diagnose hanging tests, unexpected responses,
TLS proxy failures, forwarding errors, and middleware exceptions.

## Hanging tests

### Test hangs when it calls a synchronous client

A test calls a synchronous client such as requests, boto3, urllib, or
`httpx.Client` directly from an `async def` test. The call raises a
read timeout, such as `TimeoutError` from urllib or
`httpx.ReadTimeout`, or it never returns.

The server runs on the same event loop as the test. The synchronous
call blocks that loop, so the server never reads the request. A client
with no read timeout, such as requests with its defaults, waits
forever.

Run the call in a worker thread so the loop stays free:

```python
response = await asyncio.to_thread(requests.get, server.url, timeout=5)
```

See [Synchronous clients](guide/test-suite-setup.md#synchronous-clients).

### Test hangs on next_request()

`await server.next_request()` never returns. Without a timeout, it
waits until a request arrives, so a client that never sends one hangs
the test. `next_response()`, `next_exchange()`, and
`next_closed_connection()` behave the same way.

Always pass a timeout, such as `await server.next_request(timeout=5)`.
When the time runs out, the call raises `TimeoutError` and the test
fails with a clear error. See
[Background requests](guide/test-suite-setup.md#background-requests).

`next_closed_connection()` can also wait on a connection that never
closes. An httpx client keeps its connection open in its pool until
you close the client, so close it first, or set a keep-alive policy
with `set_keep_alive()` (see
[Test connection reuse and keep-alive](guide/connections.md)).

### Module-scoped server never answers

With a server fixture scoped to the module or session, every request
fails with a read timeout. The fixture started the server on a
module-scoped event loop, but each test runs on its own
function-scoped loop. While a test runs, the server's loop isn't
running, so nothing answers.

Run the fixture and the tests on the same loop:

```python
pytestmark = pytest.mark.asyncio(loop_scope="module")


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def server_instance() -> AsyncIterator[AsyncHTTPTestServer]:
    async with AsyncHTTPTestServer() as server:
        yield server
```

If the fixture has `scope="module"` but no `loop_scope`, and
`asyncio_default_fixture_loop_scope = "function"` is set, setup fails
with `ScopeMismatch` instead. Add `loop_scope="module"` to the
fixture. See
[Shared server across tests](guide/test-suite-setup.md#shared-server-across-tests).

### Client waits for a body that never comes

The client gets the status line and headers, then waits until its
read timeout expires. The response promises more bytes than the
server sends, and the server keeps the connection open:

- `TruncateBody` sends fewer bytes than the `Content-Length` header
  states.
- A response you built with a `Content-Length` larger than its body.

To make the client see the short body immediately, close the
connection after it. Use `DropConnection(after_bytes=N)` instead of
`TruncateBody`, or add `Connection: close` to a response with a wrong
`Content-Length`. See
[Cut a response body short](guide/network-faults.md#cut-a-response-body-short)
and
[Send broken response framing](guide/responses.md#send-broken-response-framing).

### Upload stalls on 100-continue

A client that sends `Expect: 100-continue` waits before it sends the
body. `AsyncHTTPTestServer` never sends `100 Continue` on its own, so
the client waits until its own timer runs out (about one second for
curl), and a client that never gives up stalls. This also stops
`close_during_request()` from cutting an upload at
`after_body_bytes`, because the body never arrives.

Send `100 Continue` from header middleware, which runs once the
request headers arrive and before the server reads the body:

```python
async def send_continue(
    ctx: HeaderContext, call_next: HeaderNext
) -> HeaderDecision:
    if ctx.headers.headers.get("Expect", "").lower() == "100-continue":
        await ctx.send(HTTPResponse(status=100))
    return await call_next()


server.use_headers(send_continue)
```

See
[Header-phase responses](guide/middleware.md#header-phase-responses).
The `lstub` CLI has the same limitation in intercept mode; see
[Slow uploads in intercept mode](cli.md#options).

## Server setup errors

### Server not started yet error

Reading `server.url` before the server starts raises
`RuntimeError: Server not started yet`, because the OS assigns the
port only at startup. Read `server.url` inside the
`async with AsyncHTTPTestServer() as server:` block, inside your
fixture, or after `await server.start()`.

The TLS proxy raises `RuntimeError: Proxy not started yet` for the
same reason when you read `proxy.endpoint_url` or `proxy.address`, or
call `proxy.client_env_vars()`, before it starts.

### Address already in use error

Starting the server raises `OSError` with `address already in use`.
The server was created with a fixed `port=` that another process, or
another test worker, already holds. Leave `port` at its default of `0`
so the operating system picks a free port, and pass `server.url` to
the client. See
[Fixed ports and IPv6 hosts](guide/test-suite-setup.md#fixed-ports-and-ipv6-hosts).

### max_recorded_body_bytes error with forwarding

Creating the server raises:

```text
ValueError: max_recorded_body_bytes cannot be combined with forwarding, which needs the whole request
```

`max_recorded_body_bytes` keeps only the start of each request body,
but forwarding sends the whole request upstream. The constructor
rejects the option together with `forward_proxy=True`,
`upstream_client`, or `raw_forwarder`. Drop one of them. See
[Truncated request bodies](guide/large-bodies.md#truncated-request-bodies).

### Latin-1 header value error

Building a response raises
`ValueError: header value must be within the Latin-1 range` for a
value with a character such as `€`, or
`ValueError: header name must be ASCII` for a name with a non-ASCII
character. `Headers` stores names as ASCII and values as Latin-1
bytes, and the check runs when you build the headers, including
through `headers=` on `HTTPResponse.json()`. Encode such values
yourself first, for example with percent-encoding. See
[Headers class](guide/responses.md#headers-class).

## Unexpected responses

### Empty JSON response with status 200

The client gets status 200 and the body `{}`. That is the default
response, which the server sends when nothing else answers. One of
these is the cause:

- No response was configured. Call `set_json_response()`,
  `set_text_response()`, `set_raw_response()`, or
  `set_default_response()`, or set `server.handler`.
- A response sequence ran out. `set_response_sequence()` resets the
  default response to `{}`, so a response you set earlier with
  `set_json_response()` is gone. Put the response you want after the
  sequence in a handler or a route. See
  [Response sequences](guide/retries.md#response-sequences).
- A route didn't match. See the next entry.

See [Response precedence](guide/responses.md#response-precedence).

### Route never runs

A request reaches the default response or the handler instead of the
route you added. Check these in order:

- The route path is compared, as an exact string, with the request
  path including its query string. A route for `/widgets/1` doesn't
  match `/widgets/1?verbose=1`. Letter case in the path and a trailing
  slash also count; the method's case doesn't. To vary the response by
  query parameter, use a handler.
- Something earlier in the order answered first. Responder
  middleware (added with `server.use()`), the throttle, and an active
  response sequence all answer before routes, and the sequence answers
  every request regardless of path until it runs out.
- With `forward_proxy=True`, `upstream_client`, or `raw_forwarder`,
  absolute-form requests (`GET http://host/path`) are forwarded and
  never reach your routes.

See [Respond per route](guide/responses.md#respond-per-route) and
[Response precedence](guide/responses.md#response-precedence).

### Response sequence is ignored

Every request gets the static response instead of the sequence items.
`set_json_response()`, `set_text_response()`, `set_raw_response()`,
`set_default_response()`, and assigning `server.default_response` all
remove an active sequence. Call `set_response_sequence()` after them,
and put the fallback response in a handler. See
[Response sequences](guide/retries.md#response-sequences).

### Throttle never returns 429

With `set_throttle(rate_per_second=10)`, ten requests in a row all
succeed. `burst` defaults to `rate_per_second` or 1, whichever is
larger, so the bucket starts with ten tokens. Pass `burst=1` so that
a second request within 0.1 seconds gets 429. See
[Rate limiting](guide/retries.md#rate-limiting).

### Second request to a streamed response gets an empty body

The first request gets the full body and later requests get an empty
200 body, with no error. `HTTPResponse.stream()` was given a generator
or async generator through `set_default_response()`. A generator
produces its items once, so later requests find it empty.

Return a new `HTTPResponse.stream(...)` from a handler for each
request, or pass a list of items, which can be served any number of
times. See
[Reuse a streamed response](guide/streaming.md#reuse-a-streamed-response).

### Leftover configuration on a shared server

A test that shares a server with earlier tests gets a response, a 429,
or a fault that it didn't configure. `clear_requests()` clears what the
server recorded and rewinds the response sequence and throttle, but it
keeps the configuration: the default response, any active response
sequence, the handler, routes, middleware, throttle settings,
keep-alive policy, and transmission strategy. A handler set by an
earlier test answers before a later test's `set_json_response()`, and
a rewound sequence answers the next requests regardless of path.

Reset the configuration in the fixture that hands the shared server
to each test. See
[Reset state between tests](guide/test-suite-setup.md#reset-state-between-tests)
for the full list of calls and for routes and middleware, which
`clear_requests()` can't remove.

## Client connection errors

### Requests never reach the server

The server records no requests, and the client gets a response or an
error from somewhere else. httpx, requests, and urllib send plain-HTTP
requests through the proxy in an inherited `HTTP_PROXY` or
`ALL_PROXY`, even to `127.0.0.1`, unless `NO_PROXY` excludes it.

Create the client with `trust_env=False` so it ignores proxy
variables, as in `httpx.AsyncClient(trust_env=False)`, or add
`127.0.0.1` to `NO_PROXY`. The examples in these docs assume no proxy
is set for plain HTTP.

### Server disconnected without sending a response

httpx raises
`RemoteProtocolError: Server disconnected without sending a response.`
even though the test configured no fault. A handler, route handler, or
middleware raised an exception, or a handler returned `None`. The
server sends no response, closes the connection, and logs the
traceback at error level:

```text
ERROR:localstub.server.connection:Error in AsyncHTTPTestServer handler
```

The connection's `ConnectionClosed` event (returned by
`next_closed_connection()`) has `reason="error"`. Turn on logging to
see the traceback. A common cause is reading the request from the
wrong object: a handler receives a `ResponderContext`, so
`ctx.json_body` raises
`AttributeError: 'ResponderContext' object has no attribute 'json_body'`.
Read `ctx.request.json_body`, `ctx.request.headers`, and so on. A
handler that returns `None` logs
`TypeError: Unhandled response spec: NoneType`. See
[Build responses from the request](guide/responses.md#build-responses-from-the-request).

### ReadError instead of RemoteProtocolError

A test expects `httpx.RemoteProtocolError` from a closed connection
and gets `httpx.ReadError`, or the reverse. A normal close (TCP FIN)
reaches httpx as `RemoteProtocolError`, and a reset (TCP RST) as
`ReadError`. `CloseConnection(reset=True)` always sends a reset. A
close with `reset=False` also arrives as a reset when unread request
bytes are in the server's receive buffer, which is the usual case when
the server closes during an upload.

Catch `httpx.TransportError`, the base class of both, for faults
during an upload. See
[FIN and RST closes](guide/network-faults.md#fin-and-rst-closes).

## Recorded traffic

### More requests recorded than the client sent

`server.requests` has more entries than the client made successful
calls. The server records a request once its headers arrive, even
when it never reads the body to the end, such as when a fault closes
the connection mid-upload or the client gives up. Such a request has
`body_complete` set to `False`, and a client that retries adds one
entry per attempt. Throttled requests are recorded too.

Filter on `request.body_complete` when you count attempts that
reached the server. See
[Incomplete requests](guide/inspecting-requests.md#incomplete-requests).

### last_request is older than the newest request

`next_request()` sets `server.last_request` to the request it
returns, which is the oldest request no earlier call returned. Read
`server.requests[-1]` for the newest request, or use one style
throughout a test. See
[Recorded requests](guide/inspecting-requests.md#recorded-requests).

### get_request_timestamp() raises ValueError

`get_request_timestamp(request)` raises
`ValueError: Request not found in recorded requests`. The server
keeps timestamps only for requests still in `server.requests`. The
request was evicted because `recording_buffer_size` newer requests
(256 by default) arrived after it, or because `clear_requests()` ran.
Read timestamps before you clear, or raise `recording_buffer_size`;
`recording_buffer_size=None` keeps every request. See
[Request timestamps](guide/inspecting-requests.md#request-timestamps).

### Recorded body is shorter than the upload

`request.body` is shorter than what the client sent, or a trailer such
as a checksum is missing from `wire_raw_bytes`. The server was created
with `max_recorded_body_bytes`, which keeps only that many payload
bytes and drops the chunk framing and trailers after them.
`request.full_body_size` holds the full payload size, or `None` when
the server kept the whole body. Remove the limit for tests that assert
on trailers. See
[Truncated request bodies](guide/large-bodies.md#truncated-request-bodies).

### Server memory grows during large uploads

By default the server keeps the latest 256 requests, responses, and
exchanges, each with its full body, plus 256 close events. It also
keeps a byte log of up to 1 MiB in each direction for each client
address, with no limit on the number of addresses. With 1 GiB
uploads, the request bodies alone can reach 256 GiB. For large
uploads and benchmarks, create the server with
`recording_buffer_size=1`, `max_connection_bytes=0`, and
`max_recorded_body_bytes` set. See
[Bound memory use](guide/large-bodies.md#bound-memory-use).

## TLS proxy

### CERTIFICATE_VERIFY_FAILED through the proxy

httpx raises `httpx.ConnectError` with
`[SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed: unable to
get local issuer certificate`, or curl exits with code 60. The client
doesn't trust the CA that `AsyncTLSInterceptProxy` signs its
certificates with. The stub server records no request, and the proxy
logs a warning on the `localstub.tlsproxy` logger that starts with
`TLS handshake from client failed for` and names the CA file.

Pass the CA to the client, for example
`ssl.create_default_context(cafile=str(proxy.ca.ca_pem_path()))` as
httpx's `verify=`, or apply the CA variable from
`proxy.client_env_vars()` that the client reads. If you trusted the CA
by hand, note that each proxy created without `ca=` generates a new
CA. Keep one across runs with `TLSProxyCA.from_directory(path)`. See
[Configure the client in code](guide/https.md#configure-the-client-in-code)
and [Reuse a CA across runs](guide/https.md#reuse-a-ca-across-runs).

### Client ignores HTTPS_PROXY

The client goes to the real host or to another proxy even though you
set `HTTPS_PROXY`. curl, urllib, requests, botocore, and httpx prefer
an inherited lowercase `https_proxy` over `HTTPS_PROXY`, and an
inherited `NO_PROXY` or `no_proxy` can exclude the host from proxying.

Apply every variable from `proxy.client_env_vars()`. It sets both
cases of the proxy variable and clears `NO_PROXY` and `no_proxy`.
httpx reads these variables when you create the client, so set them
first. See
[Configure the client with environment variables](guide/https.md#configure-the-client-with-environment-variables).

### 400 Bad Request from the proxy

A request sent through `AsyncTLSInterceptProxy` gets
`400 Bad Request`, and the stub server records nothing. The URL starts
with `http://`, so the client sent a plain request to the proxy
instead of opening a `CONNECT` tunnel, and the proxy accepts only
`CONNECT`. Use `https://` URLs through the proxy, and point
plain-HTTP clients at `server.url`.

### 502 Bad Gateway from the proxy

In intercept mode, every HTTPS request gets `502 Bad Gateway` if you
created `AsyncTLSInterceptProxy` without `server=`. Pass the
`AsyncHTTPTestServer` that should answer.

In forward mode, `502 Bad Gateway` means the proxy couldn't connect to
the upstream or complete TLS with it, and it logs
`Failed to connect to upstream HOST:PORT: ...` as a warning. Check the
host and port. `upstream_tls=True`, the default, fails against a
plain-HTTP upstream. For an upstream with a self-signed certificate,
pass `verify_upstream=False`. See
[Record and modify real traffic](guide/real-traffic.md#recorded-traffic).

## Forwarding

### Unclosed transport warning

A `ResourceWarning: unclosed transport` appears at the end of a run,
for example under `python -X dev`. An `AsyncioClient` you passed as
`upstream_client=` was never closed. The server closes the client it
creates for `forward_proxy=True`, but never one you pass in, so its
pooled upstream connections stay open. Close it with `aclose()` or use
it with `async with`. See
[Configure the upstream client](guide/real-traffic.md#configure-the-upstream-client).

### HTTPS request through forward_proxy fails

An `https://` request through `AsyncHTTPTestServer(forward_proxy=True)`
fails to connect, such as with httpx `ConnectError`. The client opened
a `CONNECT` tunnel, which `AsyncHTTPTestServer` doesn't support. Use
`AsyncTLSInterceptProxy(default_mode="forward")` for HTTPS. See
[Forward plain HTTP](guide/real-traffic.md#forward-plain-http).

### 500 Internal Server Error from raw forwarding

With `raw_forwarder=` set, the client gets `500 Internal Server Error`
(naming either request body rewrites or framing header rewrites), and
the upstream isn't contacted. Responder middleware changed the request
body, or the `Content-Length` or `Transfer-Encoding` header. The raw
forwarder sends the body bytes as they arrived, so it can't apply
those changes. Use `forward_proxy=True` to rewrite bodies. See
[Preserve chunk framing with raw forwarding](guide/real-traffic.md#preserve-chunk-framing-with-raw-forwarding).

## Middleware

### HeaderDecision TypeError

Header middleware raises
`TypeError: Return HeaderDecision unchanged or handle it explicitly`.
The middleware tested the result of `call_next()` for truth, as in
`if not decision:`, and the result was a `CloseDuringRequest`.
`CloseDuringRequest` raises this error when converted to `bool`, so a
fault that `close_during_request()` set up can't be dropped by
accident. Return the decision unchanged, or compare it with `is True`,
`is False`, or `isinstance(decision, CloseDuringRequest)`. See
[Header middleware](guide/middleware.md#header-middleware).

### call_next() called multiple times

A middleware raises `RuntimeError: call_next() called multiple times`.
A responder, header, or sender middleware called `call_next()` more
than once for the same request, for example to retry the rest of the
chain. Call it at most once per request.

### Streamed response from header middleware

`ctx.send()` raises
`ValueError: Header middleware cannot send a streamed body`. Header
middleware passed an `HTTPResponse.stream()` or
`HTTPResponse.sse()` response to `ctx.send()`. The header phase can
send only fixed bodies. Return the stream from a handler, a route, or
responder middleware instead. See
[Header-phase responses](guide/middleware.md#header-phase-responses).

## Command-line tool

The `lstub` page has its own list of common problems, including
requests that never appear in the terminal, every request getting
`{}`, and config file errors. See
[Common issues](cli.md#common-issues) on that page.

## Related pages

- [Use localstub in a pytest suite](guide/test-suite-setup.md) covers
  fixtures, shared servers, and synchronous clients.
- [Configure stub responses](guide/responses.md) explains which
  response wins when you configure more than one.
- [Test HTTPS clients with the TLS proxy](guide/https.md) covers proxy
  and CA setup for each client.
