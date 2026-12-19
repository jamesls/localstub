# Getting started

localstub runs an asyncio HTTP server inside your test process so you
can return configured responses to a real HTTP client and inspect the
requests it sends. localstub requires Python 3.12, 3.13, or 3.14.

## Installation

The examples on this page use [httpx](https://www.python-httpx.org/)
as the client. localstub doesn't depend on httpx, so install both:

```sh
uv add localstub httpx
```

or with pip:

```sh
pip install localstub httpx
```

Any HTTP client works with localstub. In your own tests, point the
client you are testing at the server instead.

## First test

Save this as `example.py`:

```python
--8<-- "examples/getting_started.py"
```

## Run the example

```sh
python example.py
```

In a uv project, run `uv run python example.py` instead.

The asserts pass and the script prints:

```text
response: 200 {'status': 'ok'}
request line: GET /status HTTP/1.1
```

## Example walkthrough

Entering the `async with AsyncHTTPTestServer()` block starts a real
HTTP server on `127.0.0.1` using an OS-assigned free port. `server.url`
holds its base URL with a trailing slash (such as
`http://127.0.0.1:54321/`), so `f"{server.url}status"` requests
`/status`. Exiting the block shuts the server down.

`server.set_json_response({"status": "ok"})` sets a static response:
every request gets status 200, the JSON body, and
`Content-Type: application/json`. A server with no response configured
returns 200 with the JSON body `{}`.

The httpx client sends a real request over a TCP socket, and the server
records it before answering. `server.last_request` holds the most
recent request and `server.requests` holds all of them, oldest first.
Each recorded request exposes the parsed `method`, `target`, `headers`,
and `body`, plus `json_body` for JSON payloads. Header lookups ignore
case. `wire_raw_bytes` holds the exact bytes the client sent, including
any chunked framing and trailers. Use it to inspect details that `body`
strips out, such as chunk sizes in a chunked upload.

## Same test in pytest

This version runs the same test using
[pytest-asyncio](https://pytest-asyncio.readthedocs.io/) and a fixture
that starts a fresh server for each test. Install the test
dependencies:

```sh
uv add --dev pytest pytest-asyncio
```

or with pip:

```sh
pip install pytest pytest-asyncio
```

Turn on pytest-asyncio's auto mode in `pyproject.toml`, so pytest runs
`async def` tests without a marker on each one:

```toml
[tool.pytest.ini_options]
asyncio_mode = "auto"
```

Save this as `test_status.py`:

```python
--8<-- "examples/getting_started_pytest.py:test"
```

Run it with `pytest test_status.py`, or
`uv run pytest test_status.py` in a uv project.

localstub runs on asyncio, in the same event loop as your test. If you
call a synchronous client such as requests or boto3 directly from an
async test, it blocks that loop. The server can't answer, so the call
hangs until the client times out (or forever if it has no timeout).
[Use localstub in a pytest suite](guide/test-suite-setup.md) shows
how to run a synchronous client with `asyncio.to_thread()`.

## Next steps

- [Configure stub responses](guide/responses.md): error statuses,
  custom headers, per-route responses, and handlers that build a
  response from the request.
- [Inspect the requests your client sent](guide/inspecting-requests.md):
  headers, bodies, and the wire bytes of each request.
- [Test HTTPS clients with the TLS proxy](guide/https.md): test a
  client that talks HTTPS to a fixed hostname, without changing its
  code.
