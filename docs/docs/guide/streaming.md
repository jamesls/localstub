# Stream responses and server-sent events

`HTTPResponse.stream()` and `HTTPResponse.sse()` send response bodies
chunk by chunk for testing chunked downloads, progress reporting,
server-sent events (SSE), and token streams. You control each chunk's
contents, pause on timers or `asyncio.Event` objects, and abort
mid-stream to test incomplete-body handling.

## Stream a response body

`HTTPResponse.stream()` builds a response whose body the server sends
item by item as an iterable produces them. In this example a handler
streams four text chunks with a short pause after each:

```python
--8<-- "examples/streamed_response.py"
```

The server writes and flushes each chunk before reading the next item,
so each chunk goes out before any subsequent pause or wait begins. By
default the body uses chunked transfer encoding, and the server adds
`Transfer-Encoding: chunked` to the headers.

The iterable can be a list, a generator, an async generator, or any
other sync or async iterable. Each item is one of these:

| Item | What the server does |
|---|---|
| `bytes` | Sends it as one chunk. |
| `str` | Encodes it as UTF-8 and sends it as one chunk. |
| `Pause(seconds)` | Waits that many seconds before the next item. |
| `asyncio.Event` | Waits until the event is set. |
| `AbortTransmission()` | Stops the body and closes the connection. |

The server skips empty `bytes` and `str` items, because an empty chunk
would read as the end of a chunked body.

`stream()` also takes `status=` and `headers=`, like the other
`HTTPResponse` factory methods. Headers you pass override the
defaults.

### Reuse a streamed response

An async generator or a plain generator produces its items only once.
If you pass one to `set_default_response()`, the first request gets the
full body and every later request gets an empty body, with no error. To
serve a stream more than once, return a new response from a handler
for each request, as `stream_tokens()` does above. A list of items can
be served any number of times.

An `asyncio.Event` in a list stays set after the first request, so a
second request doesn't wait on it.

## Chunked and close-delimited bodies

The `chunked` argument and the headers decide how the server frames
the streamed body:

- With the default `chunked=True`, the server adds
  `Transfer-Encoding: chunked` and ends the body with the terminal
  chunk. The connection stays open as it would for a fixed body.
- With `chunked=False`, the body is close-delimited: the server adds
  `Connection: close`, sends the items with no framing, and closes the
  connection after the last one. The client reads to end of file.
- If you pass a `Content-Length` header, the server sends the items
  with no framing, and the connection stays open as it would for a
  fixed body. The items must add up to that length, because the server
  doesn't check.

```python
HTTPResponse.stream(items, chunked=False)
HTTPResponse.stream([b"ab", b"cd"], headers={"Content-Length": "4"})
```

A close-delimited body tests a client's end-of-file handling, such as
an HTTP/1.0-style download or a server that streams until it hangs up.
With the default keep-alive settings, the server records the close
with reason `connection_close` and phase `after_response`.

??? note "Responses that have no body"
    A response to a `HEAD` request, and a response with a 1xx, 204, or
    304 status, has no body on the wire. The server sends only the head
    and never reads from the iterable, and the recorded body is empty.
    `stream()` leaves `Transfer-Encoding` off a 1xx or 204 response but
    keeps it on a 304. A close-delimited response to `HEAD` doesn't
    close the connection.

## Chunk timing

`Pause(seconds)` puts a fixed gap between chunks. Use it to test a
read timeout that fires between chunks, or to make a progress bar
advance in steps.

When a test needs to check the client's state between two chunks, a
fixed pause turns into a race against the clock. Put an
`asyncio.Event` in the stream instead. The server sends everything
before the event, then waits until the test calls `set()`:

```python
--8<-- "examples/streaming_lockstep.py"
```

The client has read `progress 50%` and is blocked on the next line. The
test can now assert on whatever the client did with the first chunk,
such as a progress callback, and then release the rest.

Because the server records each request before starting the response,
`await server.next_request(timeout=...)` returns while the stream is
paused. Your test can wait for the request to arrive and then set the
event to release the rest of the body.

## End a stream early

`AbortTransmission` stops the body at that point and closes the
connection without sending the rest. The server never sends the
terminal chunk, so a chunked body is incomplete on the wire:

```python
--8<-- "examples/streaming_abort.py"
```

`AbortTransmission()` closes the connection with a FIN, and httpx
raises `RemoteProtocolError` because the chunked body is incomplete.
`AbortTransmission(reset=True)` closes it with a TCP reset (RST)
instead, and httpx raises `ReadError`. A reset can also discard bytes
the client had received but not yet read. Other clients raise their
own exceptions for these cases; see
[FIN and RST closes](network-faults.md#fin-and-rst-closes) for how the
two differ.

The server records the close as a `ConnectionClosed` event with reason
`response_aborted` and phase `response_body`, meaning the response head
was sent but the body was not finished. Items after the
`AbortTransmission` are never read.

## Server-sent events

`HTTPResponse.sse()` builds an SSE response from a list of
`(event_name, data)` pairs and sends each event as one chunk:

```python
--8<-- "examples/sse_events.py"
```

Each pair becomes an `event:` line and one or more `data:` lines,
followed by a blank line. The events in the example go out on the wire
as:

```text
event: message_start
data: {"id": "msg_1"}

event: delta
data: {"text": "Hello"}

event: delta
data: {"text": ", world"}

data: [DONE]

```

`sse()` encodes the data like this:

- A `str` is sent as is. A string with line breaks becomes one `data:`
  line per line.
- Anything else is encoded with `json.dumps()`, so a dict or list
  arrives as one line of JSON.
- A `None` event name leaves out the `event:` line, which an SSE client
  reads as the default `message` event.

`sse()` raises `ValueError` if an event name contains a line break.

The response gets `Content-Type: text/event-stream` and
`Cache-Control: no-cache` unless you pass your own values in
`headers=`. You can mix `Pause`, `asyncio.Event`, and
`AbortTransmission` items into the list, and they work as they do in
`stream()`. `sse()` also takes `status=` and `chunked=`.

`sse()` encodes the events when you call it, so the response can serve
any number of requests. To send a different stream for each request,
return a new `sse()` response from a handler.

## Client disconnects

A client that stops reading partway through a stream closes its
connection, for example when a user cancels a download or an SSE
client unsubscribes. The server watches the connection while a stream
waits on a `Pause` or an `asyncio.Event`, so it sees the client leave
without having to write another chunk:

```python
--8<-- "examples/streaming_client_disconnect.py"
```

When the client closes or resets the connection before the body ends,
the server:

- Records the close with reason `client` and phase `response_body`.
  The event's `reset` field is `True` if the server saw a reset.
- Stops reading the iterable. An async generator gets `aclose()`, so
  its `finally` blocks run.
- Records the response with only the chunks it wrote before the client
  left.

The server records the exchange once the stream finishes or aborts,
so `server.next_exchange()` waits for the entire stream and
`exchange.closed` holds the close event.

??? note "Server shutdown during a stream"
    If the server shuts down while a stream is running, it records the
    close with reason `shutdown` and stops reading the iterable.
    Shutdown waits for an async generator's cleanup to finish before
    it returns.

## Recorded body size

The recorded response holds the streamed payload in `body`, without
chunk framing. Its `wire_raw_bytes` holds the exact bytes written,
including headers and framing.

The server keeps every chunk of a streamed body in memory until the
stream ends. For a long or endless stream, cap what it keeps with
`max_recorded_body_bytes`:

```python
server = AsyncHTTPTestServer(max_recorded_body_bytes=64 * 1024)
```

The client still gets every chunk. The recorded `body` holds the first
64 KiB of the payload, and `wire_raw_bytes` ends at the same payload
byte. The same setting caps recorded request bodies, and it can't be
combined with forwarding. See
[Test large uploads and run benchmarks](large-bodies.md) for details.

??? note "Settings and hooks that don't apply to streamed bodies"
    - Transmission strategies such as `ThrottledTransmission` and
      `FaultyTransmission`, and the `write_chunk_size` constructor
      argument, apply only to fixed bodies. To shape a stream, use
      `Pause`, `asyncio.Event`, and `AbortTransmission` items.
    - [Header middleware](middleware.md#header-middleware) can't send
      a streamed response (`ctx.send()` raises `ValueError`). Return
      the stream from a handler, a route, or
      [responder middleware](middleware.md#responder-middleware)
      instead.
    - A request the client pipelines while a stream is running waits
      until the stream ends, then gets its own response on the same
      connection.

## Related pages

- [Configure stub responses](responses.md) covers handlers and routes,
  which you need to return a new stream for each request.
- [Simulate network failures and slow servers](network-faults.md)
  covers faults for fixed bodies, such as dropping the connection
  partway through a download.
- [Inspect the requests your client sent](inspecting-requests.md)
  covers exchanges and wire bytes in detail.
