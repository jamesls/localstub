# Configure stub responses

`AsyncHTTPTestServer` can return static JSON, text, or raw byte
responses, serve different responses per route, or build a response
dynamically from each incoming request. You can also control status
codes, duplicate headers, and deliberately broken framing.

## Return a fixed response

The quickest way to stub a response is to set the server's default
response. The server returns it to every request that no route,
handler, or other feature answers:

```python
--8<-- "examples/static_response.py"
```

`set_json_response()` serializes the object with `json.dumps()`.
`set_text_response()` and `set_raw_response()` cover text and bytes.
All three take the keyword arguments `status` (200 by default) and
`headers`:

```python
server.set_text_response("service unavailable", status=503)
server.set_raw_response(
    b"\x00\x01", headers={"Content-Type": "application/octet-stream"}
)
server.set_default_response(HTTPResponse.json({"ok": True}, status=202))
```

`set_default_response()` accepts an `HTTPResponse` (see the next
section) or a `CloseConnection` directly, with no `status` or
`headers` keyword arguments. You can also pass one to
`AsyncHTTPTestServer(default_response=...)` or assign
`server.default_response`. Without configuration, the server returns
`200 OK` with `{}`.

The server reads its configuration on each request, so you can change
the response mid-test and the next request gets the new one.

## Build responses with HTTPResponse

`HTTPResponse` describes one response: a status code, headers, and a
body. Its factory methods encode the body and add the headers that
describe it:

| Factory | Body sent | Headers added |
|---|---|---|
| `HTTPResponse.json(obj)` | `json.dumps(obj)`, UTF-8 encoded | `Content-Type: application/json`, `Content-Length` |
| `HTTPResponse.text(text)` | `text`, UTF-8 encoded | `Content-Type: text/plain; charset=utf-8`, `Content-Length` |
| `HTTPResponse.raw(data)` | `data` as given | `Content-Length` |

Each factory takes `status` and `headers` keyword arguments. A factory
adds a default header only if you didn't supply a header with that
name, compared case-insensitively. If you pass
`headers={"content-type": "application/problem+json"}` to
`HTTPResponse.json()`, the response has that one `Content-Type` and no
other.

You can also construct `HTTPResponse(status=..., headers=..., body=...)`
directly. The constructor adds no headers, and its `headers` field
takes a `Headers` object rather than a dict (see
[Headers class](#headers-class) below). A `str` body is sent
as UTF-8. When you send a response that has neither `Content-Length`
nor `Transfer-Encoding`, the server adds a `Content-Length` that
matches the body, so `HTTPResponse(status=500)` arrives as a 500 with
`Content-Length: 0`.

For bodies sent piece by piece, such as downloads with progress or
server-sent events, use `HTTPResponse.stream()` and
`HTTPResponse.sse()`, covered in
[Stream responses and server-sent events](streaming.md).

## Set status codes and headers

Pass `status` and `headers` to any of the `set_*_response()` methods or
`HTTPResponse` factories. `headers` accepts a dict, a list of
`(name, value)` pairs, or a `Headers` object. Use a list of pairs to
send the same header name more than once:

```python
--8<-- "examples/responses_headers.py"
```

The server writes your headers in the order and letter case you gave
them, after any defaults the factory added. That lets you test how a
client handles lowercase or unusual header names.

Any integer works as a status code. For a code that isn't in Python's
`http.HTTPStatus`, such as 299, the status line's reason phrase is
`UNKNOWN`.

If your response includes `Connection: close`, the server closes the
connection after sending it, and the client has to open a new
connection for its next request.

??? note "Responses without a body"

    The server never sends a body in a response to a `HEAD` request, or
    in a 1xx, 204, or 304 response, whatever the `HTTPResponse` holds.
    The headers are still sent, including a `Content-Length` for the
    body the response would have had. The server removes
    `Content-Length` from 1xx and 204 responses only.

## Send broken response framing

To test how a client handles a server that frames its responses
incorrectly, set the framing headers yourself. The server keeps a
`Content-Length` or `Transfer-Encoding` header you supply and writes
the body bytes exactly as given. It never chunk-encodes a `body`, so
for a chunked response you write the chunk sizes, the final `0` chunk,
and any trailers into the body yourself.

To send `Transfer-Encoding` without `Content-Length`, construct
`HTTPResponse(...)` directly. The factories and `set_*_response()`
methods skip a default header only when you supply a header with the
same name. If you pass only a `Transfer-Encoding: chunked` header to
`set_raw_response()`, the response carries both that header and a
`Content-Length` for the body.

```python
--8<-- "examples/responses_framing.py"
```

The first response declares more bytes than it sends. Without
`Connection: close`, the server would keep the connection open, and
the client would wait for the missing bytes until its read timeout.
With it, the server closes the connection after the short body, and
httpx raises `RemoteProtocolError`.

A `Content-Length` shorter than the body has a different effect. The
server still sends the whole body, so the extra bytes stay on the
connection after the declared body. A client that reuses the
connection reads them as the start of its next response; httpx then
raises `RemoteProtocolError: illegal status line`.

To cut off or corrupt a body partway through instead, see
[Simulate network failures and slow servers](network-faults.md).

## Respond per route

`add_route(method, path, handler)` sends requests for one method and
path to a handler. A handler is a function that receives the request
context and returns a response (see
[Build responses from the request](#build-responses-from-the-request)).
Requests that match no route fall through to the server's handler, if
you set one, and then to the default response:

```python
--8<-- "examples/responses_routes.py"
```

A route matches by exact comparison, with no patterns or prefixes:

- The method is compared case-insensitively, so `"get"` and `"GET"`
  register the same route.
- The path is compared as a string, letter case and trailing slash
  included, against the request target. The target includes the query
  string, so a route for `/widgets/1` doesn't match
  `/widgets/1?verbose=1`. To vary the response by query parameter,
  use a handler.
- Adding a route for a method and path that already has one replaces
  the earlier handler.

A client that uses the server as an HTTP proxy sends the full URL in
the request line, for example `GET http://api.example.com/widgets/1`
(the absolute form). Routes match the path and query of that URL, so
a route for `/widgets/1` serves both forms. The recorded
`request.target` keeps the full URL. If you configure forwarding to a
real upstream, forwarding answers absolute-form requests first, and
they never reach your routes.

## Build responses from the request

A handler builds each response from the request it answers. Set one
with the `server.handler` property or the `handler` argument to
`AsyncHTTPTestServer()`; it answers every request that no route
matched:

```python
--8<-- "examples/dynamic_response.py"
```

The handler receives a `ResponderContext`, not the request itself.
Read the request from `ctx.request`, which exposes `method`, `target`,
`headers`, `body` (`bytes`, or `None` when the request has no body),
`text`, and `json_body`. `ctx.connection.client` is the client's
`(host, port)` address, or `None` if unknown. `ctx.state` is a
per-request dict shared across middleware and handlers (see
[Request state](middleware.md#request-state)).

A handler returns an `HTTPResponse`, or a `CloseConnection` to close
the connection without responding (see
[Simulate network failures and slow servers](network-faults.md)).

Assigning `server.handler` takes effect on the next request, as the
example shows. Assign `None` to remove the handler.

### Async handlers

A handler can also be an `async def` function; the server awaits it.
An async handler can hold its response until the test is ready, for
example to check what a client does while a request is in flight:

```python
--8<-- "examples/responses_async_handler.py"
```

While one handler waits, the server keeps accepting and answering
requests on other connections.

??? note "Errors raised in a handler"

    If a handler raises an exception or returns `None`, the server
    sends no response and closes the connection. It logs the exception
    at error level with the message `Error in AsyncHTTPTestServer
    handler` on the `localstub.server.connection` logger. httpx
    reports this as `RemoteProtocolError: Server disconnected without
    sending a response`.

    The request is still recorded in `server.requests`, and the
    connection's close event in `server.closed_connections` has the
    reason `error`. If a test fails with a disconnect you didn't
    configure, check the log for the handler's traceback.

## Response precedence

If you configure more than one way to respond, the server asks each in
a fixed order, and the first that produces a response wins. Among the
settings on this page, a route that matches the request answers first,
then the handler, then the default response. Responder middleware
from `server.use()`, the throttle, an active response sequence, and
forwarding to a real service come earlier in the order, so any of them
can answer before a route does. A route that never runs usually has
one of those answering for it. See
[Response precedence](../how-it-works.md#response-precedence) for the
full order.

A response sequence and a default response cancel each other, so the
order in which you set them matters. See the note in
[Response sequences](retries.md#response-sequences).

## Headers class

`Headers` holds the headers of an `HTTPResponse` and of every recorded
request. You use it directly when you construct `HTTPResponse(...)` or
read `ctx.request.headers` in a handler.

??? note "Headers behavior"

    - Name lookup is case-insensitive: `headers["content-type"]`,
      `headers.get("Content-Type")`, and `"CONTENT-TYPE" in headers`
      all find a `Content-Type` header. `headers[name]` raises
      `KeyError` if the header is missing; `get()` returns `None` or
      the default you pass.
    - Repeated names are kept. `get()` returns the first value and
      `get_all(name)` returns every value in order, or `None` if
      there are none.
    - `items()` yields `(name, value)` pairs in their original order
      and letter case. `raw` returns the same pairs as bytes.
    - Build one with `Headers.from_items([("Name", "value"), ...])`.
      `Headers` is immutable; `patch_set({"Name": "value"})` returns a
      copy in which each given name has only the new value.
    - Names must be ASCII and values must be within the Latin-1 range.
      Anything else raises `ValueError` when you build the headers,
      including through `headers=` on a factory method.

## Related pages

- [Inspect the requests your client sent](inspecting-requests.md):
  assert on the method, headers, and body your handler received.
- [Test retries with backoff and throttling](retries.md): return errors
  first and success later with a response sequence.
- [Stream responses and server-sent events](streaming.md): send a
  body piece by piece.
