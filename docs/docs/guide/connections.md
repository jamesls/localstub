# Test connection reuse and keep-alive

localstub tracks the client `(host, port)` on every recorded request,
enforces configurable idle timeouts and per-connection request limits,
and records a `ConnectionClosed` event when each connection ends. Use
these to verify connection pooling, keep-alive limits, and
stale-connection handling in your client.

## Connection reuse

Every recorded request has a `client` attribute, the `(host, port)`
address the request came from. Requests sent on the same TCP
connection share an address, so comparing addresses shows which
requests a client sent over a reused connection:

```python
--8<-- "examples/connections_reuse.py"
```

When a connection ends, the server records one `ConnectionClosed`
event for it. The event says why the connection closed (`reason`),
where it was in the request cycle at that moment (`phase`), and how
many requests it carried (`requests_completed`). In this example the
client closed its pool while the connection was idle, so the reason is
`"client"` and the phase is `"idle"`.

To count the connections a client opened, count the distinct
addresses:

```python
connections = {request.client for request in server.requests}
assert len(connections) == 1
```

`server.closed_connections` lists the close events, oldest first.
`server.last_closed_connection` is the most recent one.
`server.next_closed_connection(timeout=...)` returns the oldest close
event that no test has read yet, and waits only when none is queued.
A test can use it to wait for the server to close a connection
instead of sleeping. If no event arrives within `timeout` seconds, it
raises `TimeoutError`. Without a timeout it waits forever.

Events from earlier connections come back first. On a server shared
across tests, call `server.clear_requests()` between tests so a test
doesn't read a close event left over from an earlier test. The queue
holds `recording_buffer_size` events (256 by default). When it is
full, the server drops the oldest unread event and counts it in
`server.dropped_closed_connections`.

## Request limit per connection

`set_keep_alive(max_requests=N)` closes each connection after the
server responds to its Nth request. The last response carries
`Connection: close`, so a well-behaved client takes the connection out
of its pool and opens a new one for the next request:

```python
--8<-- "examples/keep_alive_limit.py"
```

`server.exchanges[1].closed` is the same event that
`next_closed_connection()` returned. An exchange's `closed` attribute
holds the close event when the close was decided during that request,
and `None` otherwise; use it to tie a close to the request that
triggered it.

## Idle connection timeout

`set_keep_alive(timeout=seconds)` closes a connection when the next
request doesn't start within that many seconds after a response. By
default the response doesn't tell the client about the timeout, so the
client has to notice the close and open a new connection:

```python
--8<-- "examples/connections_idle_timeout.py"
```

The close reason is `"idle_timeout"`. Add `reset=True` to close with a
TCP reset (RST) instead of a normal close (FIN):

```python
server.set_keep_alive(timeout=0.05, reset=True)
```

`reset=True` applies only to idle timeouts. A `max_requests` close
always uses FIN.

## Keep-Alive response header

By default the server doesn't tell the client its keep-alive limits.
With `advertise=True`, each response that leaves the connection open
carries a `Keep-Alive` header with the limits, and a `keep-alive`
token in `Connection`:

```python
server.set_keep_alive(timeout=5, max_requests=100, advertise=True)
```

The response to that configuration includes these headers:

```text
Keep-Alive: timeout=5, max=100
Connection: keep-alive
```

Use this to test a client that reads the header and closes its pooled
connections before the server does. The header lists the values you
configured. `max` is the same on every response and doesn't count down
as the connection carries requests. The server leaves `timeout` out
when it isn't a whole number of seconds, and sends no `Keep-Alive`
header on a response that carries `Connection: close`. If no limit is
left to advertise, for example when the only setting is
`timeout=0.5`, the response has no `Keep-Alive` header and no
`keep-alive` token.

??? note "Keep-alive settings in detail"
    - Each call to `set_keep_alive()` replaces all four settings
      (`timeout`, `max_requests`, `reset`, `advertise`). Call it with
      no arguments to go back to the default: connections stay open
      until the client closes them, with no `Keep-Alive` header.
    - Open connections pick up a new policy at their next request, so
      a test can change it partway through.
    - The constructor arguments `keep_alive_timeout` and
      `max_requests_per_connection` set `timeout` and `max_requests`
      when the server starts.
    - The idle timer runs only on a connection that has already
      carried a request. A connection that never sends a request stays
      open until the client closes it or the server shuts down.
    - `timeout=0.0` closes the connection right after every response,
      without adding `Connection: close`. The close reason is
      `"idle_timeout"` with phase `"after_response"`. With
      `advertise=True`, each response carries `Keep-Alive: timeout=0`
      and `Connection: keep-alive`, and the server still closes.
    - A negative `timeout` or a `max_requests` below 1 raises
      `ValueError`.
    - A response that a `RawForwarder` relays byte for byte keeps the
      upstream's headers: the server doesn't add `Connection: close` or
      `Keep-Alive` to it. It still closes the connection at the
      `max_requests` limit.

## Server close during reuse

A pooled client has to handle a race. The server can close an idle
connection at the same moment the client picks that connection from
its pool and sends a request on it. The request goes out, and the
client reads end of file (or a reset) instead of a response. Some
clients retry the request on a new connection, and some report an
error.

The race is hard to hit with a timeout alone. httpx checks whether
the server has closed a pooled connection before it reuses it, so
`set_keep_alive(timeout=0.0)` usually makes httpx open a new
connection for each request without an error. To make the failure happen on every
run, have the server read the request on the reused connection and
then close without responding. `CloseConnection` does this:

```python
--8<-- "examples/connections_stale_reuse.py"
```

The close reason is `"close_response"` and the phase is `"response"`,
because the server had read the whole request and had not started a
response. `requests_completed` is 2: the server counts a request once
it has read all of it, whether or not it responded.

Pass `CloseConnection(reset=True)` to send a TCP reset instead. httpx
then raises `httpx.ReadError` instead of `httpx.RemoteProtocolError`.
[Simulate network failures](network-faults.md) covers the other
places a connection can fail, and
[Test retries with backoff and throttling](retries.md) covers asserting
on the retry itself.

## Connection close events

Each `ConnectionClosed` event has these attributes:

| Attribute | Meaning |
|---|---|
| `client` | The `(host, port)` address of the client, the same value as `request.client`. |
| `reason` | Why the connection closed. See [Close reasons](#close-reasons). |
| `phase` | Where the connection was in the request cycle when the close was decided. See [Close phases](#close-phases). |
| `reset` | For a close the server started, whether it asked for a TCP reset. For reason `"client"`, whether the server saw a reset from the client. It doesn't report what the client saw. |
| `requests_completed` | Requests the server read in full on this connection, whether or not it responded to them. |
| `bytes_read` | Bytes the server read from the socket. |
| `bytes_consumed` | Bytes the server parsed as part of a request. |
| `bytes_written` | Bytes the server wrote to the socket. |
| `timestamp` | When the close was decided, as a UTC `datetime`. |

`bytes_read` can be larger than `bytes_consumed` when the client sent
bytes the server never parsed, such as a pipelined request that
arrived after the server decided to close.

The server records the first close decision and ignores later ones.
For example, if `CloseConnection` closes the connection and the server
then shuts down, the event keeps the reason `close_response`.

### Close reasons

The `reason` values make up the `CloseReason` literal type, which you
can import from `localstub` to annotate a helper or check every
reason.

| Reason | Cause | Typical phase |
|---|---|---|
| `client` | The client closed the connection or reset it. | Any phase |
| `protocol_error` | The server couldn't parse the request. | `request_headers`, `request_body` |
| `request_read` | [Header middleware](middleware.md#header-middleware) returned `False` or `CloseDuringRequest`, stopping the request read. | `request_body`, `response` |
| `close_response` | A handler, route, middleware, sequence, or default response returned `CloseConnection`. See [Close instead of responding](network-faults.md#close-instead-of-responding). | `response` |
| `connection_close` | Normal HTTP rules ended the connection: `Connection: close` on the request or response, an HTTP/1.0 request without keep-alive, or a `101` response. | `after_response` |
| `response_aborted` | The server stopped writing a response body partway through: a `DropConnection` step in a `FaultyTransmission`, an `AbortTransmission` in a [streamed body](streaming.md#end-a-stream-early), or a `drop_after` from a `RawForwarder` [response transformer](real-traffic.md#modify-real-responses). See [Cut a response body short](network-faults.md#cut-a-response-body-short). | `response_body` |
| `idle_timeout` | The `timeout` from `set_keep_alive()` expired, or it is `0.0`. | `idle`, `after_response` |
| `max_requests` | The connection reached `max_requests` from `set_keep_alive()`. | `after_response` |
| `shutdown` | The server shut down, for example when its `async with` block ended. | Any phase |
| `error` | A handler or middleware raised an exception. If the server hadn't written a response yet, the client gets none. | Any phase |

A `request_read` close on a request with no body, such as a `GET`,
reports phase `response`, because the server had already read the
whole request. That request counts toward `requests_completed`.

### Close phases

The `phase` values make up the `ClosePhase` literal type, which you
can also import from `localstub`.

| Phase | Connection state |
|---|---|
| `idle` | Waiting for the first byte of the next request. |
| `request_headers` | Reading the request line and headers. |
| `request_body` | Headers read, body not yet complete. |
| `response` | Request read in full, no response bytes written yet. |
| `response_body` | Response headers written, body not finished. |
| `after_response` | Response written in full. |

??? note "Ordering and retention of close events"
    The server publishes a close event when it finishes with a
    connection, so `next_closed_connection()` returns events in that
    order, not in the order the closes were decided. When several
    connections close at once, match an event to its request through
    `exchange.closed` or the `client` address.

    `closed_connections` keeps the most recent `recording_buffer_size`
    events (256 by default), the same limit as `requests`.
    `clear_requests()` empties it along with the other recorded
    traffic.

## Connection byte logs

??? note "Read the raw bytes of a whole connection"
    `request.wire_raw_bytes` holds the bytes of one request. To see
    everything that crossed a connection, including several requests
    and their responses in order, read the connection byte log with
    the client address:

    ```python
    --8<-- "examples/connections_byte_log.py"
    ```

    - `get_connection_bytes_received(client)` returns the request
      bytes the server parsed from that address.
      `get_connection_bytes_sent(client)` returns the bytes it wrote.
      Both return `None` for an address the server hasn't logged.
    - The server keeps the most recent `max_connection_bytes` bytes in
      each direction (1 MiB by default). `None` keeps everything, and
      `0` turns the log off.
      `get_connection_dropped_bytes_received(client)` and
      `get_connection_dropped_bytes_sent(client)` return how many older
      bytes it discarded.
    - The log is keyed by address. If the operating system gives a new
      connection the same port as an earlier one, both connections
      write to the same log.
    - The log outlives the connection, so you can read it after the
      close. `clear_requests()` deletes it.

## Related pages

- [Simulate network failures and slow servers](network-faults.md)
- [Test retries with backoff and throttling](retries.md)
- [Inspect the requests your client sent](inspecting-requests.md)
