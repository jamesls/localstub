# Test retries with backoff and throttling

localstub provides response sequences, monotonic request timestamps, and
token-bucket throttling for testing client retry logic. You can return
transient errors or dropped connections before a final success, count attempts
and measure backoff delays, and enforce rate limits with
`429 Too Many Requests` responses. Several examples below define a small httpx
retry helper as a stand-in for your client code.

```python
--8<-- "examples/retry_sequence.py"
```

The server answers the first two requests with 503 and the third with JSON.
The client allows four attempts, so the test passes only if the client retried
twice and stopped once it got a 200.

## Response sequences

`set_response_sequence()` takes a list of responses and serves them in order,
one per request that reaches the sequence, regardless of method, path, or
connection. The sequence is shared across all clients and connections, so a
client that opens a new connection to retry still gets the next item.

Some requests are recorded in `server.requests` without consuming a sequence
item: requests stopped by [header middleware](middleware.md#header-middleware),
throttled requests, and requests answered early by
[responder middleware](middleware.md#responder-middleware). See
[Response precedence](../how-it-works.md#response-precedence) for the full
order.

An item is either an `HTTPResponse` or a `CloseConnection`, which closes the
connection instead of responding. See [Dropped connections](#dropped-connections)
below.

When the list runs out, the server answers as if no sequence were set: a
matching route, then the handler, then the default response. Use a route or a
handler to control what comes after the sequence:

```python
--8<-- "examples/retries_sequence_fallback.py"
```

The sequence answers before routes and the handler, so a route doesn't run
until the sequence is used up. `clear_requests()` rewinds the sequence to its
first item, which lets a test reuse one server across several retry scenarios.

??? note "Call order with static responses"
    The static response methods and `set_response_sequence()` each undo the
    other, so call order matters:

    - `set_json_response()`, `set_text_response()`, `set_raw_response()`,
      `set_default_response()`, and assigning `server.default_response` all
      remove the sequence.
    - `set_response_sequence()` resets the default response to an empty JSON
      object (`{}`) with status 200.

    So if you call `set_json_response()` and then `set_response_sequence()`,
    requests after the sequence runs out get `{}`, not your JSON. If you call
    them in the other order, the sequence is gone. To return a fixed response
    after the sequence, use a handler or a route as in the example above.

## Retry limits

To check that a client gives up, make every request fail. A default response
answers every request, so the server never runs out of failures:

```python
--8<-- "examples/retries_give_up.py"
```

`server.requests` holds every request the server received, including each
retry, so its length is the number of attempts the client made.

## Dropped connections

`CloseConnection()` tells the server to read the request in full, write
nothing, and close the connection. A client sees this as the server hanging up
without a response. With httpx, the request raises `httpx.RemoteProtocolError`.

```python
--8<-- "examples/connection_close.py"
```

The server records one close event (`ConnectionClosed`) per connection. A
close caused by `CloseConnection` has reason `close_response` and phase
`response`. The phase says where the connection was when it closed: `response`
means the server read the request in full and wrote no response.

In `server.exchanges`, the exchange for a `CloseConnection` has `response` set
to `None` and `closed` set to that `ConnectionClosed` event.

Real servers mix HTTP errors and dropped connections, and a client may handle
the two through different code paths. A sequence can mix both:

```python
--8<-- "examples/retries_mixed_faults.py"
```

Each recorded request carries `client`, the `(host, port)` of the connection
it arrived on. Comparing `client` values shows which attempts shared a
connection. The 503 left the connection open, so the client sent its second
attempt on it. The close forced the third attempt onto a new connection.

To close on every request, pass a `CloseConnection` to
`set_default_response()`.

To test a retry after the server hangs up partway through an upload, register
`close_during_request(after_body_bytes=N, times=1)` with
`server.use_headers()`. The server reads `N` bytes of the first request's body,
closes the connection, and answers the retry as usual. See
[Close partway through an upload](network-faults.md#close-partway-through-an-upload).

??? note "Resets and delayed closes"
    `CloseConnection` takes two optional arguments:

    - `reset=True` asks for an abortive TCP close (RST) instead of an
      ordinary close (FIN). Clients often raise a different error for a
      reset: httpx raises `httpx.ReadError` instead of
      `httpx.RemoteProtocolError`. Both are subclasses of
      `httpx.TransportError`. The close event records `reset=True`.
    - `delay` holds the connection open for that many seconds before
      closing. The server doesn't read from the connection during the delay.
      Use it to test a client's read timeout. `delay` must not be negative.

    [Simulate network failures and slow servers](network-faults.md) covers
    these and other faults, such as closing partway through a request body.

## Backoff timing

`get_request_timestamp(request)` returns the time at which the server finished
reading a request, from the monotonic clock (`time.monotonic()`). The gap
between two attempts' timestamps includes the client's backoff delay:

```python
--8<-- "examples/retries_backoff_timing.py"
```

Each gap includes the client's sleep plus the time to send the response and
the next request, so assert a lower bound. An upper bound that holds on your
machine can fail on a loaded CI machine. Set the lower bound a fixed margin
below the delay, larger than one clock tick: asyncio can end a sleep up to one
tick early, and a tick is about 16 ms on Windows.

`get_request_timestamp()` raises `ValueError` for a request that is no longer
in `server.requests`. The server keeps the most recent `recording_buffer_size`
requests (256 by default), and `clear_requests()` removes them all.

## Rate limiting

`set_throttle()` makes the server rate limit requests with a token bucket. Each
request takes a token, and the bucket refills at `rate_per_second` tokens per
second. A request that arrives when the bucket is empty is throttled: the
server returns 429 Too Many Requests instead of the response it would
otherwise send.

```python
--8<-- "examples/rate_limiting.py"
```

The default throttle response is a 429 with the text body `Too Many Requests`
and a `Retry-After` header. `Retry-After` is the number of seconds until the
bucket has a token again, rounded up to a whole number and at least 1. With
`rate_per_second=0.1`, a throttled request gets `Retry-After: 10`.

`set_throttle()` also takes these keyword arguments:

- `burst` is the bucket's capacity, the number of requests the server accepts
  back to back before throttling. It defaults to `rate_per_second` or 1,
  whichever is larger, and must be at least 1.
- `key` is a function that takes a `RecordedHTTPRequest` and returns a
  hashable key. Each key gets its own bucket. By default all requests share
  one bucket.
- `response` replaces the default 429.

`set_throttle()` raises `ValueError` if `rate_per_second` is 0 or less, or if
`burst` is less than 1.

### Custom throttle responses

Some services signal throttling with a status other than 429, or with an error
body the client parses. Pass an `HTTPResponse` as `response` to return that
instead. This example also throttles each path separately and then turns
throttling off with `clear_throttle()`:

```python
--8<-- "examples/retries_throttle_custom.py"
```

??? note "Building the throttle response per request"
    `response` also accepts a function. The server calls it with the
    throttled request and a decision object and sends the `HTTPResponse` it
    returns. The decision's `retry_after_seconds` attribute holds the seconds
    until a token is available, and `key` holds the request's throttle key.

### Throttling with other responses

The throttle runs before the response sequence. A throttled request doesn't
consume a sequence item, so the next request that gets through receives it
instead. Throttled requests are still recorded in `server.requests`.

Calling `set_throttle()` again replaces the previous throttle and starts with
full buckets. `clear_requests()` refills every bucket and rewinds the response
sequence.

## Related pages

- [Simulate network failures and slow servers](network-faults.md) for faults
  partway through a request or response.
- [Test connection reuse and keep-alive](connections.md) for clients that
  retry on pooled connections.
- [Inspect the requests your client sent](inspecting-requests.md) for
  asserting on each attempt's headers and body.
