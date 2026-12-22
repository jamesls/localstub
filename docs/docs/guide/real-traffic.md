# Record and modify real traffic

localstub can sit between a client and a real service (the upstream)
as a recording proxy. It forwards each request upstream, relays the
response back, and records both sides. You can also modify or inject
faults into upstream responses without changing client code.

The examples below use a second local `AsyncHTTPTestServer` as the
upstream so they run without network access. For HTTPS proxy and CA
setup, see [Test HTTPS clients with the TLS proxy](https.md).

## Minimal example

This example forwards an HTTPS request through the TLS proxy and
checks what the proxy recorded:

```python
--8<-- "examples/tls_forwarding.py"
```

`default_mode="forward"` puts the proxy in forward mode. The client
opens a tunnel with `CONNECT`, and the proxy completes the TLS
handshake with a certificate for the requested host, signed by its CA.
The proxy then decrypts each request, sends its bytes unchanged to the
host and port named in the `CONNECT` request, and relays the response.
In the default intercept mode, a local stub server answers instead and
the upstream is never contacted.

The example sets `upstream_tls=False` only because its stand-in
upstream speaks plain HTTP. For a real HTTPS service, leave it at its
default of `True`. The proxy then verifies the upstream's certificate
against the system trust store. Pass `verify_upstream=False` to skip
that check, for example for a staging server with a self-signed
certificate.

## Forwarding options

localstub can forward traffic in three ways:

- TLS forward mode, `AsyncTLSInterceptProxy(default_mode="forward")`,
  handles clients that call `https://` URLs through an HTTPS proxy.
  Use it for most real services.
- The HTTP forward proxy, `AsyncHTTPTestServer(forward_proxy=True)`,
  handles clients that call `http://` URLs through an HTTP proxy. It
  sends each request upstream as a new HTTP message, so
  [responder middleware](middleware.md#responder-middleware) can
  rewrite requests and responses.
- Raw forwarding, `AsyncHTTPTestServer(raw_forwarder=RawForwarder())`,
  also handles `http://` URLs. Use it when the upstream must receive
  the request body with its original chunk framing and trailers.

The [mode comparison](#mode-comparison) table below lists what each
one preserves.

## Recorded traffic

The proxy records each forwarded request together with the upstream's
response as an exchange. Read them with `next_request()`,
`next_response()`, and `next_exchange()`. Each takes a `timeout` in
seconds and raises `TimeoutError` if nothing arrives in time.

In forward mode, the proxy records:

- The request as the client sent it, decrypted. `wire_raw_bytes`
  holds the exact bytes, `target` is the path the client requested
  (`/health`), and `client` is the client's address.
- The response as the upstream sent it, including its
  `wire_raw_bytes`. If the upstream compressed the body with gzip,
  `body` holds the decompressed bytes while `wire_raw_bytes` and the
  client keep the compressed ones.

The recording always describes the upstream response, even when a
response transformer (described below) changes what the client
receives.

`AsyncTLSInterceptProxy` has no `requests` or `exchanges` lists of its
own. To keep recorded lists, pass a server via `server=`: the proxy
then writes into that server's recorder, populating `server.requests`,
`server.responses`, `server.exchanges`, the `last_*` properties, and
the `next_*()` queues. See
[Inspect the requests your client sent](inspecting-requests.md).

```python
async with AsyncHTTPTestServer() as server:
    async with AsyncTLSInterceptProxy(
        default_mode="forward", server=server
    ) as proxy:
        ...
    assert server.exchanges[0].request.target == "/health"
```

Forward mode records no connection close events, so
`closed_connections` stays empty, `next_closed_connection()` times
out, and each forwarded exchange has `closed` set to `None`.

To save forwarded traffic to a file, write each exchange with
`JSONLTrafficWriter`:

```python
with open("traffic.jsonl", "a", encoding="utf-8") as fp:
    writer = JSONLTrafficWriter(fp)
    writer.write_exchange(await proxy.next_exchange(timeout=1.0))
```

To record a client you can't run from Python, such as the AWS CLI or
curl, run `lstub --mode forward --output traffic.jsonl`, point the
client at it, and make the client trust the proxy's CA. See
[Client setup](../cli.md#client-setup) for the trust settings and for
`--ca-dir`, which keeps the same CA across runs.

If the proxy can't connect to the upstream, or the upstream's response
can't be parsed, the client receives `502 Bad Gateway` with an empty
body and the proxy closes the connection. The recorded exchange has
`response` set to `None`.

## Inject faults into real responses

Pass `response_transformer` to change upstream responses before the
client sees them. `fault_step_transformer()` builds a transformer from
the same fault steps you use with the stub server's
`FaultyTransmission`: `ByteFlip`, `TruncateBody`, `Delay`, and
`DropConnection`. This example flips one bit in the body to test how a
client handles a corrupted response:

```python
--8<-- "examples/tls_fault_injection.py"
```

The steps run in order on the response body, and each sees the body
the previous step produced. `Delay(seconds)` waits before sending the
response. See
[Simulate network failures and slow servers](network-faults.md) for
what each step does on the stub server.

??? note "Fault steps in forward mode"
    Fault steps behave differently in forward mode than on the stub
    server, because the proxy rebuilds the response around the new
    body:

    - The proxy sends the transformed body with a `Content-Length`
      that matches it, and drops `Content-Encoding` and
      `Transfer-Encoding`. With `TruncateBody`, the client receives a
      shorter, well-formed response. On the stub server, the client
      instead waits for bytes that never arrive.
    - `DropConnection(after_bytes=N)` counts from the first byte of the
      status line, not the first byte of the body. To cut the
      connection partway through the body, add the length of the
      status line and headers to `N`.
    - The steps see the decompressed body when the upstream used gzip,
      and the client receives the transformed body uncompressed.

## Modify real responses

For changes the fault steps don't cover, write your own transformer.
A transformer is a function, sync or async, that receives a
`TransformContext` and returns a `TransformResult`. Its type is
`ResponseTransformer`, exported from `localstub`. This example
replaces every JSON response with a `503` while passing other
responses through:

```python
--8<-- "examples/forward_transformer.py"
```

`TransformContext` describes the upstream response:

- `status` and `reason`: the status code and reason phrase.
- `headers`: the response headers, as an `email.message.Message`.
- `body`: the body, decompressed if the upstream used gzip.
- `wire_raw_bytes`: the response exactly as the upstream sent it.

The transformer doesn't see the request. To decide based on the
request, use the HTTP forward proxy with responder middleware, as
described in [Mix stubbed and forwarded responses](#mix-stubbed-and-forwarded-responses).

`TransformResult` says what to send. Every field is optional, and an
empty `TransformResult()` relays the upstream response unchanged:

- `override_response`: an `HTTPResponse` to send instead of the
  upstream response. A streamed response (`HTTPResponse.stream()`)
  raises `ValueError`.
- `body`: a new body. The proxy keeps the upstream status line and
  headers, drops `Content-Encoding` and `Transfer-Encoding`, and sets
  `Content-Length` to the new body's length. A response to HEAD, or a
  `204` or `304` response, has no body, so the proxy ignores `body`
  and relays the upstream response unchanged. `override_response`
  takes precedence over `body`.
- `delay_before`: seconds to wait before sending.
- `drop_after`: close the connection after sending this many bytes of
  the response, counting from the first byte of the status line.
- `drop_reset`: with `drop_after`, close with a TCP reset (RST)
  instead of a normal close (FIN).

The proxy calls the transformer once for each final response. It
relays informational `1xx` responses, such as `100 Continue`,
unchanged.

## Forward plain HTTP

`AsyncHTTPTestServer(forward_proxy=True)` turns the stub server into an
HTTP forward proxy. A client configured to use it as a proxy sends
requests with the full URL in the request line, which HTTP calls the
absolute form (`GET http://host/path HTTP/1.1`). The server forwards
each of these requests to the host in the URL and returns the
upstream's response:

```python
--8<-- "examples/forward_http_proxy.py"
```

The server records the request with its absolute-form `target`.
`effective_path` gives the path and query string alone. The server
forwards only absolute-form requests. A request with a plain path
(`GET /items`) goes to your routes, handler, or default response as
usual.

The server sends each request upstream through an `AsyncioClient`,
localstub's built-in HTTP client. Because it builds a new HTTP message
from the parsed request, the upstream doesn't receive the client's
exact bytes:

- The server drops `Connection` and the other hop-by-hop headers, and
  sets `Host` and `Content-Length` itself. A chunked upload arrives
  upstream with a `Content-Length` header.
- The client receives the upstream body with a `Content-Length`
  header. Upstream trailer fields arrive as ordinary headers.
- `AsyncioClient` doesn't follow redirects, keep cookies, decode
  compressed bodies, or read proxy environment variables.
- `AsyncioClient` keeps upstream connections open and reuses them for
  later requests to the same scheme, host, and port. If the upstream
  closes a reused connection before sending any of the response,
  `AsyncioClient` sends a GET, HEAD, OPTIONS, TRACE, PUT, or DELETE
  request once more, so the upstream can receive it twice. It doesn't
  resend other methods, such as POST.

If the upstream can't be reached, the client receives
`502 Bad Gateway` with a body that names the error.

The server writes forwarded responses like its own, so a transmission
strategy set with `server.set_transmission_strategy()`, such as
`FaultyTransmission` or `ThrottledTransmission`, applies to them. See
[Simulate network failures and slow servers](network-faults.md).

`AsyncHTTPTestServer` doesn't handle `CONNECT`, so it can't forward
`https://` URLs. Use [TLS forward mode](#minimal-example) for HTTPS.

### Mix stubbed and forwarded responses

The server checks its own settings before forwarding, in this order:
responder middleware added with `use()`, then the throttle from
`set_throttle()`, then the response sequence from
`set_response_sequence()`. Any of them can answer a request locally.
Requests they pass on are forwarded, and routes and the handler never
see them. This example fails the first request with a `503` and
forwards the next one:

```python
--8<-- "examples/forward_stub_first.py"
```

Responder middleware can also change a real response: it calls
`call_next()`, which forwards the request, and edits the `HTTPResponse`
that comes back. Unlike a transformer, the middleware sees the request
too. See
[Customize request handling with middleware](middleware.md) and
[localstub request handling](../how-it-works.md) for the full order.

### Configure the upstream client

`forward_proxy=True` creates an `AsyncioClient` with default settings.
The server owns that client and closes it when the server closes. To
change timeouts, TLS verification, or pool limits, create the client
yourself and pass it as `upstream_client`:

```python
--8<-- "examples/forward_upstream_client.py"
```

The server never closes a client you pass in, so you can share one
client across several servers. Close it yourself, as the example does
with `async with`. Passing both `forward_proxy=True` and
`upstream_client` raises `ValueError`.

??? note "AsyncioClient settings"
    All arguments are keyword-only.

    | Argument | Default | Meaning |
    |---|---|---|
    | `connect_timeout` | `30.0` | Seconds to wait for a connection. `None` waits forever. |
    | `read_timeout` | `300.0` | Seconds to wait for the whole exchange after connecting. `None` waits forever. |
    | `verify_tls` | `True` | Verify `https://` upstreams against the system trust store. |
    | `max_connections_per_origin` | `10` | Connections open at once to one scheme, host, and port. |
    | `max_idle_connections` | `20` | Idle connections kept for reuse across all hosts. |
    | `idle_timeout` | `5.0` | Seconds an idle connection is kept. |
    | `max_read` | `8192` | Bytes read from the socket at a time. |

## Preserve chunk framing with raw forwarding

The HTTP forward proxy rebuilds each request, so the upstream never
sees the client's chunk sizes or trailers. To test a client whose chunk
framing matters, such as one that sends a checksum in a trailer, pass a
`RawForwarder` instead:

```python
--8<-- "examples/forward_raw.py"
```

A `RawForwarder` sends the upstream the request body exactly as it
arrived (`wire_body_bytes`), including chunk framing and trailers. It
changes only the request line and some headers:

- The request line uses the path instead of the full URL
  (`PUT /upload HTTP/1.1`).
- `Host` is set to the host and port from the URL.
- `Connection`, `Proxy-Connection`, `Proxy-Authorization`,
  `Proxy-Authenticate`, and any header that `Connection` names are
  removed.

The forwarder relays the upstream's response bytes to the client
unchanged, including `1xx` responses, and opens a new upstream
connection for each request. For an `https://` URL in the request line,
it connects to the upstream over TLS and verifies its certificate
unless you pass `RawForwarder(verify_upstream=False)`.

The server records the upstream's status, headers, and body.
`wire_raw_bytes` on the recorded response holds the bytes the client
received. `RawForwarder` also accepts `response_transformer`, which
works as described in [Modify real responses](#modify-real-responses).
Pass `decompress_body=True` to record and transform gzip bodies
decompressed. If you pass `raw_forwarder` together with
`forward_proxy=True` or `upstream_client`, raw forwarding handles
every proxy request.

??? note "Request rewrites with raw forwarding"
    Responder middleware can rewrite a request's method, target, and
    headers before raw forwarding, and the upstream receives the
    rewritten request line and headers. It can't rewrite the body or
    the `Content-Length` and `Transfer-Encoding` headers. The forwarder
    sends the body bytes as they arrived, so a changed body or framing
    header would produce a request whose headers don't match its body.

    If middleware changes the body, the server answers
    `500 Internal Server Error` with the text
    `Raw proxy forwarding does not support request body rewrites.` and
    doesn't contact the upstream. A changed `Content-Length` or
    `Transfer-Encoding` header gets a `500` that names framing header
    rewrites. To rewrite bodies, use `forward_proxy=True`, which
    rebuilds the request from the rewritten value.

    A request whose `Connection` header names `Content-Length` or
    `Transfer-Encoding` gets `400 Bad Request`, because removing that
    header would change how the upstream reads the body.

## Mode comparison

| | TLS forward mode | HTTP forward proxy | Raw forwarding |
|---|---|---|---|
| Client URLs | `https://` | `http://` | `http://` |
| Request the upstream receives | The client's bytes, unchanged | Rebuilt: hop-by-hop headers dropped, `Host` and `Content-Length` regenerated | Path-only request line, `Host` replaced, proxy headers dropped, body bytes unchanged |
| Request chunk framing and trailers | Kept | Lost | Kept |
| Response the client receives | Upstream bytes, unchanged | Rebuilt with `Content-Length` | Upstream bytes, unchanged |
| Request rewrites in middleware | Not available | Method, target, headers, and body | Method, target, and headers |
| Response changes | `response_transformer` | Responder middleware, or a transmission strategy (`set_transmission_strategy()`) | `RawForwarder(response_transformer=...)` |
| Upstream connections | One per request | Pooled and reused | One per request |
| Recorded response body for gzip | Decompressed | Compressed | Compressed unless `decompress_body=True` |

## Common issues

- The client receives `502 Bad Gateway` from the proxy. See
  [502 Bad Gateway from the proxy](../troubleshooting.md#502-bad-gateway-from-the-proxy).
- `ResourceWarning: unclosed transport` appears at the end of a test
  run. See
  [Unclosed transport warning](../troubleshooting.md#unclosed-transport-warning).
- The recorded response doesn't match what the client received. A
  response transformer changed the response, and the proxy records the
  upstream response, not the transformed one.
- An `https://` request through `forward_proxy=True` fails to connect.
  See
  [HTTPS request through forward_proxy fails](../troubleshooting.md#https-request-through-forward_proxy-fails).
- Creating the server raises `ValueError` about
  `max_recorded_body_bytes`. See
  [max_recorded_body_bytes error with forwarding](../troubleshooting.md#max_recorded_body_bytes-error-with-forwarding).

## Related pages

- [Test HTTPS clients with the TLS proxy](https.md)
- [Simulate network failures and slow servers](network-faults.md)
- [Run localstub from the command line](../cli.md)
