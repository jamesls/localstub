# Test large uploads and run benchmarks

By default, localstub retains recent request and response bodies plus
per-connection byte logs so tests can assert on them afterward. During
multi-gigabyte uploads or throughput benchmarks, those recordings
dominate server memory use. Three constructor arguments keep memory
constant, and `write_chunk_size` cuts server CPU use on large TLS
downloads.

## Bound memory use

```python
server = AsyncHTTPTestServer(
    recording_buffer_size=1,
    max_connection_bytes=0,
    max_recorded_body_bytes=1024,
)
```

- `recording_buffer_size=1` keeps only the latest request, response,
  exchange, and closed-connection event.
- `max_connection_bytes=0` turns off the per-client byte log
  (`get_connection_bytes_received()` and
  `get_connection_bytes_sent()`).
- `max_recorded_body_bytes=1024` keeps only the first 1024 bytes of
  each request body. The server still reads every body to its end, so
  framing and keep-alive still work. It also keeps only the first 1024
  bytes of each streamed response body (`HTTPResponse.stream()`).
  Without the limit, the recorded response keeps every streamed chunk.

With all three settings, memory use stays constant regardless of body
size or request count. This example sends four 64 MiB uploads to a
server configured this way and checks what it recorded:

```python
--8<-- "examples/large_uploads.py"
```

## Recorded data

With the default settings, the server keeps the following:

- Each recorded request holds its body. The request's wire bytes
  (`wire_raw_bytes`) are the exact bytes the client sent: request
  line, headers, and body. For a `Content-Length` body, the wire bytes
  reuse the body's bytes and are built only when you read them, so the
  request holds one copy of the body. For a chunked body, the wire
  bytes include the chunk framing, so the request holds them in
  addition to the body.
- Each recorded response refers to the `bytes` body of the
  `HTTPResponse` you configured instead of copying it. If every
  download serves the same `bytes` object, the server holds one copy
  of it however many responses it records.
- The server keeps the most recent `recording_buffer_size` requests,
  responses, exchanges, and closed-connection events (256 by default).
  `None` keeps all of them.
- For each client host and port, the server keeps a byte log of the
  most recent `max_connection_bytes` bytes received and the most
  recent `max_connection_bytes` bytes sent (1 MiB each by default).
  `None` keeps every byte.

With the defaults, a stream of 1 GiB `Content-Length` uploads keeps up
to 256 GiB of request bodies. The byte logs add to that. Each new
connection comes from a new client port, so it adds a byte log of up
to 2 MiB that the server keeps until you call `clear_requests()`,
however small `recording_buffer_size` is. `max_connection_bytes=0`
removes this cost.

## Truncated request bodies

If a request body is longer than `max_recorded_body_bytes`, the server
truncates the recorded body:

- `request.body` holds the first `max_recorded_body_bytes` bytes of
  the payload. Handlers and middleware see the same prefix.
- `request.full_body_size` is the number of payload bytes the client
  sent. If the server kept the whole body, it is `None`.
- `request.wire_raw_bytes` ends at the same payload byte. The server
  doesn't record the chunk framing or trailers that follow, such as a
  trailing checksum.

Forwarding a request to a real server (`forward_proxy`,
`upstream_client`, or `raw_forwarder`) needs the whole body. The
constructor raises `ValueError` if you pass `max_recorded_body_bytes`
with any of them.

## Run a benchmark endpoint

The server runs on one asyncio event loop. Run it in its own process
so the client under test doesn't compete with it for the same CPU core
and interpreter lock. This script serves an 8 MiB object with the same
memory settings as above. Run it with `--serve` to listen on port 8080
until you stop it. Without `--serve`, it sends one request to check
the endpoint and exits.

```python
--8<-- "examples/benchmark_server.py"
```

The `lstub` CLI also accepts `--max-recorded-body-bytes` and
`--write-chunk-size`, but only when the CLI answers requests itself
(`--mode intercept`, or `--mode http-proxy` with `--config-file`). The
CLI prints every exchange to the console, which adds time to each
request, so use a script like the one above for benchmarks.

## Large TLS downloads

`AsyncTLSInterceptProxy` is the HTTPS proxy that decrypts a client's
traffic and passes the requests to your server (see
[Test HTTPS clients with the TLS proxy](https.md)). By default, the
server sends each response body in one write. Through the proxy, that
write encrypts the whole body into buffers as large as the body, and
filling those buffers costs CPU in page faults and cache misses.

If you set `write_chunk_size`, the server splits each body into writes
of at most that many bytes and waits for each write to drain before it
sends the next. The buffers then stay small. The proxy has no
`write_chunk_size` argument, so set it on the `AsyncHTTPTestServer`
you pass to the proxy as `server=`:

```python
server = AsyncHTTPTestServer(
    recording_buffer_size=1,
    max_connection_bytes=0,
    write_chunk_size=256 * 1024,
)
proxy = AsyncTLSInterceptProxy(server=server)
```

`write_chunk_size` doesn't apply to streamed bodies from
`HTTPResponse.stream()`, which go out one item at a time.

`write_chunk_size` helps only over TLS, and only with some clients. In
one test on a 2-core machine, the AWS CRT downloaded 1 GiB through the
TLS proxy in 8 MiB ranged GETs over 10 connections. With 256 KiB
writes, server CPU use fell by about 37% and throughput rose from
about 9.5 to 11.5 Gbps. Write sizes from 64 KiB to 512 KiB gave about
the same results. A client that read 10 connections with Python's
`ssl` module saw server CPU use fall by a similar amount, but its
throughput fell from about 5 to 3.4 Gbps because less data is queued
for each reader.

Measure with your own client before you turn on `write_chunk_size`.

## Related pages

- [Inspect the requests your client sent](inspecting-requests.md#wire-bytes)
  covers `wire_raw_bytes` and the recording limits.
- [Test connection reuse and keep-alive](connections.md#connection-byte-logs)
  covers reading the byte log with `get_connection_bytes_received()`.
- [Run localstub from the command line](../cli.md) covers running a stub server
  without writing Python.
