# Inspect the requests your client sent

`AsyncHTTPTestServer` records every request it receives, both as
parsed HTTP fields and as exact wire bytes including chunked framing
and trailers. It also records responses, paired exchanges, monotonic
timestamps, and optional JSON Lines traffic logs for debugging
failing tests.

## Recorded requests

The server records every request it reads. `server.requests` lists
them oldest first, and `server.last_request` is the most recent one:

```python
--8<-- "examples/inspecting_requests.py"
```

The server records each request as soon as it finishes reading it. For
static responses, handlers, routes, and responder middleware, that
happens before the response is sent, so the request is already in
`server.requests` when your client call returns.

The exception is [header middleware](middleware.md#header-middleware)
that sends a final response early (such as a `413` rejection before
the body arrives). In that case, the server records the request only
after it finishes or stops reading the body, which may happen after
the client receives the response. Use
`await server.next_request(timeout=...)` or
`await server.next_exchange(timeout=...)` instead of reading
`server.requests` immediately.

Each entry is a `RecordedHTTPRequest`. It has these fields of the
parsed request:

- `method` and `target`. The target is the request-target from the
  request line as the client sent it, such as
  `/v1/items?dry_run=true`. localstub doesn't split or decode it.
- `headers`, a `Headers` object. Lookups by name ignore case, and
  `headers["name"]` and `headers.get("name")` return the first value.
  `headers.get_all("name")` returns every value of a repeated header.
- `body`, the payload as `bytes` after any chunked framing is removed.
  It is `None` when the request had neither `Content-Length` nor
  `Transfer-Encoding`, and `b""` when the request declared an empty
  body.
- `text`, the body decoded as UTF-8, with invalid bytes replaced. It
  is `""` when there is no body.
- `json_body`, the body parsed as JSON. It is `None` when the body is
  absent or empty. It raises `json.JSONDecodeError` when the body
  isn't valid JSON, and `UnicodeDecodeError` when the body isn't text
  in UTF-8, UTF-16, or UTF-32. Both are subclasses of `ValueError`.
- `http_version`, such as `"1.1"`.

The parsed fields come from `recorded.request` (an `HTTPRequest`).
`as_received` always holds the original `HTTPRequest` parsed off the
wire. On entries in `server.requests`, both are identical because
middleware rewrites don't alter the recording; they differ only on the
rewritten copy passed down the middleware chain (see
[Request rewrites](middleware.md#request-rewrites)).

??? note "Absolute-form targets from proxy clients"

    A client that uses the server as an HTTP proxy sends the full URL
    in the request line, so `target` is a value such as
    `http://example.com/v1/items`. For those requests,
    `is_proxy_request` is `True`, `target_uri` is a `ParsedURI` with
    `scheme`, `host`, `port`, and `path`, and `effective_path` is the
    path and query (`/v1/items`). For an ordinary request,
    `target_uri` is `None` and `effective_path` is the target.

## Requests from background tasks

When the client runs in a background task, or the code under test
sends requests on its own schedule, wait for each request with
`await server.next_request(timeout=...)` instead of sleeping:

```python
--8<-- "examples/inspecting_next_request.py"
```

`next_request()` reads from a buffer of requests that no call has
returned yet. It returns the oldest one, waiting if the buffer is
empty. A request that arrived before the call is still returned, so
you can start the client before you start waiting. If no request
arrives within `timeout` seconds, it raises `TimeoutError`. Without a
timeout it waits forever, so always pass one in tests.

The buffer is separate from `server.requests`: reading the list
doesn't consume anything from the buffer, and `next_request()` doesn't
remove anything from the list. It does set `server.last_request` to
the request it returns, which can be older than the newest request the
server has read.

## Wire bytes

The wire bytes of a request are the exact bytes the server read from
the socket for it: the request line, the headers, the blank line, and
the body with its framing. `wire_raw_bytes` holds all of them, and
`wire_body_bytes` holds the part after the blank line. For a chunked
upload, `body` is the decoded payload, while `wire_body_bytes` keeps
each chunk-size line, the terminating zero-length chunk, and any
trailer fields, as the client sent them. httpx can't send trailers,
so this example has none:

```python
--8<-- "examples/chunked_upload.py"
```

Use the wire bytes to check details that a parsed request hides: how
the client split the body into chunks, whether it sent a checksum
trailer such as `x-amz-checksum-crc32`, and the exact case and order
of its header names. `headers.items()` also keeps names in the case
and order the client sent them, and `headers.raw` returns the
undecoded `(name, value)` byte pairs.

If you set `max_recorded_body_bytes` on the server, the recorded body
and wire bytes stop after that many payload bytes, so a trailer at the
end of a long body isn't recorded.
[Test large uploads and run benchmarks](large-bodies.md) covers that
setting.

## Incomplete requests

A request is recorded even when the server never reads it to the
end. Its `body_complete` attribute is then `False`, `body` holds the
payload bytes read before the read stopped, and `wire_raw_bytes` holds
the bytes read up to that point, framing included. This happens when:

- The server stops reading on purpose before the body reaches its
  end, because header middleware returned `False` or a
  `CloseDuringRequest`, for example through `close_during_request()`.
- The client closes or resets the connection before it sends the
  whole body.
- The body can't be parsed, such as a malformed chunk-size line.
- The server shuts down, or header middleware raises an exception,
  while the request is being read.

If a request has no body, or its body is no longer than
`after_body_bytes`, the server finishes reading it before closing and
sets `body_complete=True`. To detect every request cut off by
`CloseDuringRequest`, check `exchange.closed.reason == "request_read"`.

The server records a request only once its headers are complete. A
connection that closes partway through the headers leaves no request
behind.

This example stops reading the first upload after 4 bytes of its
body, then accepts a second attempt:

```python
--8<-- "examples/inspecting_partial_request.py"
```

An incomplete request still counts in `server.requests`, so a client
that retries after a failed upload produces one entry per attempt.
Check `body_complete` when you count attempts that reached the
server. [Simulate network failures and slow servers](network-faults.md)
shows how to make the server stop reading at a chosen point.

## Client addresses

`client` is the `(host, port)` address of the connection a request
arrived on, or `None` if the server couldn't read it. Each open
connection has its own client port, so two requests with the same
address arrived on the same connection. The exception is a port the
operating system reuses after an earlier connection closed:

```python
--8<-- "examples/inspecting_client_address.py"
```

This is how you check that a client reuses pooled connections.
[Test connection reuse and keep-alive](connections.md) covers
connection reuse and the events the server records when a connection
closes.

## Responses and exchanges

The server also records each response it sends, and pairs it with its
request in an exchange. An exchange is one request, the response the
server sent for it, and their timestamps:

```python
--8<-- "examples/inspecting_exchanges.py"
```

`server.responses` lists `RecordedHTTPResponse` objects, oldest first,
and `server.last_response` is the most recent one. Each has `status`,
`reason`, `headers`, `body`, and `wire_raw_bytes`. `headers` holds
the headers of the response you configured. The wire bytes show
what the server actually sent, including headers it adds when writing,
such as `Connection: close` or a `Content-Length` the response didn't
set.

`server.exchanges` lists `RecordedExchange` objects, oldest first, and
`server.last_exchange` is the most recent one. Each has:

- `request` and `response`, the same objects that appear in
  `server.requests` and `server.responses`. `response` is `None` when
  the server sent no response, for example after a `CloseConnection`
  fault, or after an incomplete request that header middleware didn't
  answer.
- `request_timestamp` and `response_timestamp`, wall-clock `datetime`
  values in UTC. `response_timestamp` is `None` when `response` is.
- `interim_responses`, a tuple of the 1xx responses other than
  `101` that header middleware sent before the final response, such as
  a `100 Continue`. The server doesn't send `100 Continue` on its own;
  [Customize request handling with middleware](middleware.md) shows how
  to send one.
- `closed`, the `ConnectionClosed` event when the connection's close
  was decided during this exchange, otherwise `None`. Its `reason`
  says why the connection closed, such as `"request_read"` or
  `"client"`.

The server records an exchange after it finishes writing the
response, or after it decides to close the connection without one.
For an ordinary response to an async client on the test's event loop,
the exchange is recorded before the client call returns, so you can
read `server.exchanges` directly. For a streamed or throttled
response, or a client running in another thread, await
`server.next_response(timeout=...)` or
`server.next_exchange(timeout=...)` instead.
`server.next_exchange_nowait()` returns the next queued exchange or
`None` without waiting.

## Request timestamps

`server.get_request_timestamp(request)` returns the time the server
finished reading a request, or stopped reading it, as a
`time.monotonic()` value in seconds. Subtract two timestamps to
measure the gap between requests, such as the backoff delay between a
failed attempt and its retry.
[Test retries with backoff and throttling](retries.md) uses this to
assert on retry delays.

The server keeps timestamps only for requests still in
`server.requests`. If the request has been evicted from
`server.requests`, the call raises `ValueError`.

## Recording limits

The server keeps the most recent 256 requests, responses, exchanges,
and connection close events. Set `recording_buffer_size` to change the
limit, or to `None` to keep everything:

```python
--8<-- "examples/inspecting_recording_limits.py"
```

The limit also applies to the buffers behind `next_request()`,
`next_response()`, `next_exchange()`, and `next_closed_connection()`.
When one of those buffers is full, the server drops its oldest entry
that no call has returned. `server.dropped_requests`,
`dropped_responses`, `dropped_exchanges`, and
`dropped_closed_connections` count those drops. They don't count
entries that left the history lists. A test that never calls
`next_request()` sees `dropped_requests` grow once the server has
read more requests than the limit.

`server.clear_requests()` empties the history lists and the buffers,
so a server shared between tests starts each one with no recorded
traffic. [Use localstub in a pytest suite](test-suite-setup.md) covers
what else it resets.

## Save traffic to a JSON Lines file

After a test fails, a file of the recorded traffic shows what the
client sent without rerunning the test. localstub writes recorded
exchanges as JSON Lines, one JSON object per exchange per line:

```python
--8<-- "examples/jsonl_dump.py"
```

`dump_server_traffic_jsonl(server, output)` writes the exchanges the
server holds when you call it and returns how many it wrote. `output`
is a `Path` or an open text file. With a `Path`, it overwrites the
file, or appends with `mode="a"`. `start` and `end` select a slice of
`server.exchanges`. It can only write exchanges still in the history,
so the recording limit caps what it can save.

`record_traffic_jsonl(server, output)` is a synchronous context
manager (`with`, not `async with`) that appends each exchange to
`output` as it completes and flushes after every line. `output` must
be a `Path`. You can read the file while the test runs, and it writes
every exchange completed inside the block regardless of the recording
limit. `exclude` takes a function that receives the
`RecordedHTTPRequest` and returns `True` to skip that exchange. If
writing a line or calling `exclude` raises, the server keeps serving,
no further lines are written, and the first error is raised when the
block exits.

The `lstub` command-line tool's `--output` option writes the same
format.

??? note "Record format"

    Each line is an object with these keys:

    - `timestamp`: the request timestamp, ISO 8601 in UTC.
    - `request`: `method`, `path` (the request target), `client`
      (`{"host": ..., "port": ...}` or `null`), `headers`, `body`,
      `body_complete`, and `raw_wire_bytes`. Requests in absolute
      form also have `target_host`, `target_port`, and
      `effective_path`.
    - `response_timestamp` and `response`: `null` when the server sent
      no response. Otherwise `response` has `status`, `reason`,
      `headers`, `body`, and `raw_wire_bytes`.
    - `interim_responses`: a list in the same format as `response`.
    - `closed`: the connection close event or `null`, with `client`,
      `reason`, `phase`, `reset`, `requests_completed`, `bytes_read`,
      `bytes_consumed`, `bytes_written`, and `timestamp`.

    `raw_wire_bytes` is base64. It is the only field that holds the
    exact bytes:

    - `headers` is a JSON object keyed by header name as sent, so a
      repeated header keeps only its last value.
    - A request `body` is `null` when the recorded `body` is `None` or
      isn't valid UTF-8, and `""` when the request declared an empty
      body.
    - A response `body` is the decoded text of everything after the
      response headers on the wire, so a chunked response's body
      includes its chunk framing. It is `null` when those bytes aren't
      valid UTF-8.

??? note "Writing records to another destination"

    `exchange_to_json_obj(exchange)` returns the record for one
    exchange as a `dict`. `JSONLTrafficWriter(fp)` wraps any open text
    file, and its `write_exchange(exchange)` method writes one record
    as a line. Each write flushes the file unless you construct the
    writer with `JSONLTrafficWriter(fp, flush_each=False)`. For
    example, to print every exchange of a failing test:

    ```python
    import json

    from localstub import exchange_to_json_obj

    for exchange in server.exchanges:
        print(json.dumps(exchange_to_json_obj(exchange), indent=2))
    ```

## Common issues

- More requests in `server.requests` than the client made successful
  calls: incomplete requests are recorded too. See
  [Incomplete requests](#incomplete-requests).
- A test that awaits `next_request()` hangs: no request arrived and
  the call had no timeout. Pass `timeout=`.
- `server.last_request` is an older request than expected: a
  `next_request()` call set it to the request it returned.

[Troubleshooting](../troubleshooting.md) lists more problems and fixes.

## Related pages

- [Configure stub responses](responses.md): return the status, headers,
  and body each test needs.
- [Test retries with backoff and throttling](retries.md): count attempts
  and measure the delay between them.
- [Simulate network failures and slow servers](network-faults.md): make
  a request fail at a chosen point and inspect what was recorded.
