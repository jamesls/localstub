# localstub

localstub is a Python library and CLI for testing HTTP clients and
SDKs against a real HTTP server instead of mocks. It runs an asyncio
HTTP server in your test process, returns responses you configure
(including errors, slow responses, and disconnects), and records each
request exactly as it arrived on the wire so your tests can inspect it.

localstub also includes a TLS intercept proxy so you can test an HTTPS
client without changing its code. Set the proxy and CA bundle
environment variables returned by `proxy.client_env_vars()`, and the
client's HTTPS traffic goes to the stub server instead of the real
host. You can also forward traffic through the proxy to record or
modify requests to a real service.

!!! warning "Pre-1.0 software"

    localstub is under active development. There may be breaking API
    changes until the 1.0.0 GA release.

## Example

An httpx client, configured with the proxy's address and CA
certificate, requests `https://api.example.test/widgets` through the
TLS intercept proxy. The proxy decrypts the request and
passes it to a local test server, which returns a canned JSON response
and records what the client sent:

```python
--8<-- "examples/tls_intercept.py"
```

`proxy.ca` is the certificate authority (CA) that signs a certificate
for each host the client requests. Because the client trusts this CA,
the certificate for `api.example.test` passes verification. Each proxy
generates a fresh CA by default; pass a `TLSProxyCA` as `ca=` to reuse
one across runs (see
[Reuse a CA across runs](guide/https.md#reuse-a-ca-across-runs)). In
your own tests, replace httpx with the client you are testing.

## Use cases

- Retries and backoff: return 503 errors or dropped connections before
  a success, count the attempts, and rate limit with 429 responses.
  See [Test retries with backoff and throttling](guide/retries.md).
- Timeouts and network faults: close or reset the connection at a
  chosen point, stall before or during the response, and cut short or
  corrupt a response body. See
  [Simulate network failures and slow servers](guide/network-faults.md).
- Wire framing: check chunk sizes, checksum trailers, and header case
  and order in the bytes the client sent. See
  [Inspect the requests your client sent](guide/inspecting-requests.md#wire-bytes).
- Connection reuse: limit requests per connection, close idle
  connections, and see which requests shared a connection. See
  [Test connection reuse and keep-alive](guide/connections.md).
- Streaming: send chunked response bodies and server-sent events at a
  pace you control. See
  [Stream responses and server-sent events](guide/streaming.md).
- Unmodified HTTPS clients: intercept traffic from clients you can't
  change, such as boto3 or curl. See
  [Test HTTPS clients with the TLS proxy](guide/https.md).
- Command-line stubbing: run the proxy and stub server from a shell
  with `lstub` for curl, the AWS CLI, or any other client. See
  [Run localstub from the command line](cli.md).

## Comparison with client-side mocking

Mocking at the client layer (patching your HTTP library or swapping in
a fake transport) verifies that your code *called* the client. It
doesn't verify what goes on the wire. With localstub, your client does
everything for real: it opens a connection, serializes headers, frames
the body, and parses the response. That's where bugs like incorrect
chunked framing, missing headers, or broken retry logic live.

## Limitations

localstub does not cover these cases:

- No HTTP/2 or HTTP/3 support. The server speaks HTTP/1.x, and the TLS
  proxy negotiates only `http/1.1`, so you can't test HTTP/2 or HTTP/3
  client behavior.
- Asyncio-only Python API. Because the server runs on an asyncio event
  loop, a synchronous client such as requests or boto3 must run in a
  worker thread, or it blocks the loop and hangs the test. See
  [Synchronous clients](guide/test-suite-setup.md#synchronous-clients).
- No schema validation. localstub is not a contract-testing or
  API-mocking framework and doesn't validate requests or responses
  against an OpenAPI or other schema. Your tests assert on the
  recorded requests directly.

## Installation

```sh
uv add localstub
```

or with pip:

```sh
pip install localstub
```

localstub supports Python 3.12, 3.13, and 3.14.

## Next steps

- [Getting started](getting-started.md): write your first test
  against a plain-HTTP stub server.
- [localstub request handling](how-it-works.md): learn how the server picks
  a response and what it records.
- [Use localstub in a pytest suite](guide/test-suite-setup.md): set up
  fixtures and test synchronous clients.
