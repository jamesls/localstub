# Use localstub in a pytest suite

`AsyncHTTPTestServer` listens on a local port and answers requests on
the asyncio event loop that started it, so tests run as `async def`
functions on that same loop. With a pytest-asyncio fixture, you can
start a fresh server per test, share one across a module, or run
synchronous clients such as requests and boto3 in a worker thread
without blocking the loop.

## Test dependencies

Install pytest and pytest-asyncio alongside localstub. The examples on
this page use httpx as the client under test:

```sh
uv add --dev localstub pytest pytest-asyncio httpx
```

Then turn on pytest-asyncio's auto mode in `pyproject.toml`:

```toml
[tool.pytest.ini_options]
asyncio_mode = "auto"
asyncio_default_fixture_loop_scope = "function"
```

In auto mode, pytest-asyncio runs every `async def` test without a
`@pytest.mark.asyncio` marker. Setting
`asyncio_default_fixture_loop_scope` silences a pytest-asyncio
deprecation warning and runs each async fixture on the test's own
event loop.

## Server fixture

A fixture that starts a server and stops it after the test gives each
test a clean server:

```python
--8<-- "examples/pytest_fixture.py"
```

The `async with` block starts the server on a free port before the
test and shuts it down after the test, closing any connections still
open. Each test configures the responses it needs, and
`server.requests` holds only that test's requests.

The `__main__` block lets the file run as a plain script with the
same settings as the `pyproject.toml` snippet above. In your project,
put the fixture in `conftest.py` and run `pytest`.

Starting and stopping a server takes about 0.3 ms on a laptop, so
give each test its own server unless the client under test is
expensive to set up.

## Client configuration

`server.url` is the server's base URL, such as
`http://127.0.0.1:52817/`. The port changes on every run, so read it
from the fixture rather than hard-coding it. The URL ends in a slash,
so append paths without a leading one: `f"{server.url}widgets/1"`.

Most clients take a base URL or endpoint setting. Pass `server.url`
to it:

```python
httpx.AsyncClient(base_url=server.url)
boto3.client("s3", endpoint_url=server.url)
```

`server.url` raises `RuntimeError` if you read it before the server
starts.

## Fixed ports and IPv6 hosts

By default the server listens on `127.0.0.1` on a free port chosen
by the operating system (`port=0`). Pass `port=` when a client
can only reach a port you set in advance, such as one in a config
file:

```python
AsyncHTTPTestServer(port=8080)
```

If another process holds the port, starting the server raises
`OSError`. Tests that run in parallel can't share a fixed port.

Pass `host="::1"` to listen on IPv6 loopback. `server.url` puts
the address in brackets, as in `http://[::1]:52817/`.

Pass an IP address rather than `localhost` for `host`. With
`host="localhost"`, the server can bind both `127.0.0.1` and `::1` on
different OS-assigned ports, while `server.url`, `server.host`, and
`server.port` report only the first listener. A client given
`server.url` reaches that listener, but a client that builds its own
URL from `localhost` and `server.port` can resolve `localhost` to the
other address and hit the wrong port.

## Shared server across tests

Some clients are slow to build or bind to one URL for their lifetime,
such as an SDK client created once per test module. For those, start
one server per module and reset its recorded state before each test
with `clear_requests()`:

```python
--8<-- "examples/suite_shared_server.py"
```

A module-scoped server needs a module-scoped event loop. The
`loop_scope="module"` argument starts the fixture on the module's
loop, and `pytestmark = pytest.mark.asyncio(loop_scope="module")` runs
the tests on that loop too. If the tests run on their own
function-scoped loops instead, the server's loop isn't running while
the test sends its request: the server never answers, and the client
waits until its read timeout expires. With the
`asyncio_default_fixture_loop_scope = "function"` setting above, a
module-scoped async fixture without `loop_scope` fails at setup with
`ScopeMismatch`.

The `server` fixture is a plain `@pytest.fixture` because
`clear_requests()` is synchronous and needs no event loop.

### Reset state between tests

`clear_requests()` clears what the server recorded and restarts any
response sequence and throttle. It doesn't remove any response
configuration.

It resets:

- `requests`, `responses`, `exchanges`, and `closed_connections`, along
  with `last_request`, `last_response`, `last_exchange`, and
  `last_closed_connection`.
- The queues behind `next_request()`, `next_response()`,
  `next_exchange()`, and `next_closed_connection()`. Unread items are
  discarded, and `dropped_requests`, `dropped_responses`,
  `dropped_exchanges`, and `dropped_closed_connections` reset to 0.
- Request timestamps. `get_request_timestamp()` raises `ValueError`
  for any request recorded before the call.
- Per-client byte logs read with `get_connection_bytes_received()`
  and `get_connection_bytes_sent()`.
- The position in a [response sequence](retries.md#response-sequences),
  so the next request gets the first item again.
- The [throttle](retries.md#rate-limiting) token buckets, so every
  throttle key starts with a full burst allowance again.

It keeps:

- The default response (set via `set_json_response()`,
  `set_text_response()`, `set_raw_response()`, or
  `set_default_response()`).
- `server.handler`, routes added with `add_route()`, and
  [middleware](middleware.md) added with `server.use()`,
  `server.use_headers()`, or `server.use_sender()`, including any
  state a middleware holds (such as the remaining count in
  `close_during_request(times=...)`).
- The response sequence's items and the `set_throttle()` settings.
- The [keep-alive policy](connections.md).
- The [transmission strategy](network-faults.md).
- Any callback set with `set_request_headers_handler()`. There is no
  method to remove it, and the `server` fixture in the example above
  doesn't reset it; to undo one, set a callback that returns `True`.
- Open connections.

A test on a shared server can't always override what an earlier test
left behind. `set_json_response()`, `set_text_response()`,
`set_raw_response()`, and `set_default_response()` replace the default
response and remove any response sequence, but middleware, the
throttle, routes, and `server.handler` all run before the default
response (see [Response precedence](responses.md#response-precedence)).
If an earlier test set a handler, a later test's `set_json_response()`
has no effect. If an earlier test set a throttle, later tests can get
429 responses.

To keep tests independent, the `server` fixture in the example resets
everything a test can change and remove:

- `server.set_json_response({})` restores the default response and
  removes any active response sequence.
- `server.handler = None` removes the handler.
- `server.clear_throttle()` turns off throttling.
- `server.set_keep_alive()` with no arguments restores unlimited
  keep-alive.
- `server.set_transmission_strategy(ImmediateTransmission())` restores
  the default transmission strategy.

localstub has no method to remove a route, so add routes only in the
module-scoped fixture (where every test in the module shares them) or
give tests that need custom routes their own server. Add middleware in
the module-scoped fixture too. To remove middleware, clear the
`server.responder_middlewares`, `server.header_middlewares`, and
`server.sender_middlewares` lists, which also removes middleware the
module-scoped fixture added.

??? note "Connections that outlive a test"
    `clear_requests()` doesn't close connections. If a client from an
    earlier test keeps a connection open, that connection's close
    event is recorded whenever it closes, which may be during a later
    test. Its counters, such as `requests_completed`, include requests
    from before the `clear_requests()` call. If a test asserts on
    `closed_connections`, give it its own server or its own client.

    A connection that stays open across `clear_requests()` also stops
    appearing in the per-client byte logs:
    `get_connection_bytes_received()` returns `None` for it. Use a new
    connection if a test reads those logs.

## Synchronous clients

A synchronous client such as requests, boto3, or urllib blocks the
calling thread until a response arrives. Calling it directly inside an
`async def` test blocks the event loop running the server, so the
server never reads the request. The call then times out, or hangs
forever if the client has no default read timeout (as with requests).

The call that hangs looks like this inside an `async def` test,
where `fetch_widget()` is a function that uses a synchronous client:

```python
widget = fetch_widget(server.url, 7)  # Blocks the loop; hangs.
```

Run the synchronous call in a worker thread with
`asyncio.to_thread()` instead. The event loop stays free to run the
server while the thread waits:

```python
widget = await asyncio.to_thread(fetch_widget, server.url, 7)
```

The complete example:

```python
--8<-- "examples/sync_client.py"
```

The example uses `httpx.Client` (httpx's synchronous client) as a
stand-in. The same pattern works for any blocking client: wrap the
blocking call in `await asyncio.to_thread(...)` inside your
`async def` test.

## Background requests

Some clients send requests on their own schedule: a heartbeat, a
background upload, or a delayed retry. Instead of sleeping and then
checking `server.requests`, await `next_request()`:

```python
--8<-- "examples/suite_next_request.py"
```

`next_request()` returns the oldest request that no earlier
`next_request()` call returned, including requests that arrived before
the call. It waits only when every recorded request has already been
returned. With `timeout=`, it raises `TimeoutError` after that many
seconds. Without a timeout, it waits forever, so a client that never
sends the request hangs the test. Always pass a timeout in tests.

The queue holds at most `recording_buffer_size` unread requests (256
by default). When it is full, the oldest unread request is dropped
and `dropped_requests` goes up by one.

## Related pages

- [Configure stub responses](responses.md) covers static responses,
  routes, and handlers.
- [Inspect the requests your client sent](inspecting-requests.md)
  covers what each recorded request holds.
- [Troubleshooting](../troubleshooting.md) lists fixes for hanging
  tests and other common problems.
