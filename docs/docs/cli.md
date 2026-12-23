# Run localstub from the command line

The `lstub` command runs localstub's HTTPS proxy and stub server from
the shell, without writing Python. Use it with curl, the AWS CLI, or
any other HTTP client to stub responses, inspect live traffic, and
save exchanges to a file. Installing localstub (see
[Getting started](getting-started.md)) installs `lstub` automatically.

## Stub HTTPS responses for curl

Start `lstub` in intercept mode so it decrypts each HTTPS request and
returns a stub response instead of contacting the real host:

```sh
lstub --mode intercept --ca-dir ./lstub-ca
```

`lstub` prints the address it listens on, the certificate authority
(CA) it signs certificates with, and the environment variables a client
needs:

```text
lstub listening on 127.0.0.1:8888
CA certificate: /home/me/project/lstub-ca/ca.pem
Keystore: /home/me/project/lstub-ca/ca.p12

Client environment:
export HTTPS_PROXY=http://127.0.0.1:8888
export https_proxy=http://127.0.0.1:8888
export NO_PROXY=''
export no_proxy=''
export SSL_CERT_FILE=/home/me/project/lstub-ca/ca.pem
export REQUESTS_CA_BUNDLE=/home/me/project/lstub-ca/ca.pem
export CURL_CA_BUNDLE=/home/me/project/lstub-ca/ca.pem
export AWS_CA_BUNDLE=/home/me/project/lstub-ca/ca.pem

Press Ctrl+C to stop
```

`lstub` keeps running in that terminal. In a second terminal, paste the
`export` lines, then send a request:

```console
$ curl -i https://api.example.com/hello
HTTP/1.1 200 Connection Established

HTTP/1.1 200 OK
Content-Type: application/json
Content-Length: 2

{}
```

The first status line is the proxy accepting curl's tunnel. The second
is the stub response. Without a config file, `lstub` answers every
request with `200 OK` and the JSON body `{}`. The hostname doesn't need
to exist, because curl sends it to the proxy instead of resolving it.

The first terminal prints each decrypted request and response:

```text
── REQUEST

GET /hello HTTP/1.1
Host: api.example.com
User-Agent: curl/8.7.1
Accept: */*

──


── RESPONSE 200

HTTP/1.1 200 OK
Content-Type: application/json
Content-Length: 2

{}

──
```

Press Ctrl+C to stop `lstub`. To return other responses, pass a
[response config file](#response-config-file) with `--config-file`.

## Modes

`--mode` picks what `lstub` does with each request. The default is
`forward`.

| Mode | Client traffic | Responses come from |
|---|---|---|
| `forward` | HTTPS, through the proxy | The real host |
| `intercept` | HTTPS, through the proxy | The config file, or `{}` |
| `http-proxy` | Plain HTTP | The real host, or the config file when you pass `--config-file` |

Pick `forward` to see what a client sends to a real service and what
the service returns. Pick `intercept` to control what an HTTPS client
receives, for example to return an error or close the connection. Pick
`http-proxy` for a client that talks plain HTTP.

Both `forward` and `intercept` modes accept only `CONNECT` requests,
which HTTPS clients use to open a proxy tunnel. A plain `http://`
request sent to `lstub` in these modes gets `400 Bad Request`. The
environment variables `lstub` prints don't set `HTTP_PROXY`, so a
client doesn't send `http://` URLs to `lstub` at all.

### Forward mode

In forward mode, `lstub` decrypts each HTTPS request and sends it to
the host the client asked for. It relays the response to the client
unchanged, then prints the request and response. `lstub` checks the
upstream host's certificate against the operating system's trust
store. If it can't connect to the host or the certificate check fails,
the client gets `502 Bad Gateway` and `lstub` logs a warning with the
cause.

Forward mode ignores `--config-file`, `--keep-alive-timeout`, and
`--max-requests-per-connection`. It rejects `--max-recorded-body-bytes`
and `--write-chunk-size`.

### Intercept mode

In intercept mode, every HTTPS request goes to a stub server, whatever
host and port the client asked for. The stub server answers from the
config file, or with `200 OK` and `{}` without one. `lstub` never
contacts the real host. The `Host` header in the printed request shows
which host the client meant.

### HTTP proxy mode

In `http-proxy` mode, `lstub` is a plain HTTP server. It operates in
one of two sub-modes, shown on the startup banner's `Mode:` line:

- `forward` (no `--config-file`): a request sent through the proxy,
  with a full URL such as `GET http://api.example.com/items`, goes to
  that host and the response is relayed back. If the host can't be
  reached, the client gets `502 Bad Gateway` with the error in the
  body. A request sent to `lstub` directly, such as
  `curl http://127.0.0.1:8888/items`, gets `200 OK` and `{}`.
- `record` (with `--config-file`): every request gets the configured
  responses, whether the client sent it through the proxy or directly.
  This makes `lstub` a standalone stub server for any plain HTTP
  client.

```sh
lstub --mode http-proxy
curl -x http://127.0.0.1:8888 http://example.com/
```

`http-proxy` mode doesn't decrypt HTTPS. It answers a `CONNECT` request
with a stub response instead of opening a tunnel, so an HTTPS client
fails. If the stub response is `2xx`, the client takes it as an open
tunnel and fails its TLS handshake. Any other status fails the
`CONNECT` itself, which curl reports as `CONNECT tunnel failed`. Use
`forward` or `intercept` mode for HTTPS.

In both sub-modes, `lstub` answers `Expect: 100-continue` with
`100 Continue`, so clients send upload bodies immediately.

## Client setup

In `forward` and `intercept` modes, the printed `export` lines set
both `HTTPS_PROXY` and `https_proxy`, clear `NO_PROXY` and
`no_proxy`, and point common CA bundle variables at `lstub`'s CA
certificate. This routes a client's HTTPS traffic to `lstub` and makes
it trust the proxy's CA.
[Configure the client with environment variables](guide/https.md#configure-the-client-with-environment-variables)
lists each variable and the clients that read it.

[Test HTTPS clients with the TLS proxy](guide/https.md#per-client-settings)
covers clients that ignore these variables, including Java, which uses
the `ca.p12` keystore.

Without `--ca-dir`, `lstub` creates a new CA in temporary files each
time it starts, so the paths change and you paste new `export` lines
after every restart. With `--ca-dir DIR`, the first run creates
`ca.pem`, `ca.key`, and `ca.p12` in `DIR`, and later runs load them.
The paths stay the same, so you can set the variables once or add the
CA to a client's configuration. `ca.key` is the CA's private key:
anyone with it can sign certificates that clients trusting this CA
will accept, so keep `DIR` out of version control.

??? note "CA directory rules"

    `lstub` loads the existing CA when `DIR` holds exactly one `.pem`
    file and one `.key` file, whatever their names. It refuses to start
    with a `ValueError` when `DIR` holds more than one `.pem` or `.key`
    file, or only one of the pair. Generating a new CA in that case
    could overwrite the surviving file. `DIR` is created if it doesn't
    exist.

## Response config file

The config file is a JSON object that sets the responses `lstub`
returns in intercept mode and in `http-proxy` mode. Pass it with
`--config-file` (or `-f`). `lstub` reads it once at startup.

The top-level object accepts two keys:

- `response`: one response, returned for every request.
- `responses`: a list of responses, returned in order, one per
  request. After the list runs out, every later request gets `200 OK`
  and `{}`. An empty list has no effect (requests fall back to
  `200 OK` and `{}`).

If the object has both keys, `lstub` uses `responses`. If it has
neither, `lstub` exits with
`ValueError: Config must have either 'response' or 'responses' key`.

A single response:

```json
{
  "response": {
    "type": "json",
    "status": 404,
    "body": {"error": "NoSuchKey"}
  }
}
```

A sequence that fails twice and then succeeds, for testing a client's
retries:

```json
{
  "responses": [
    {"type": "json", "status": 503, "body": {"error": "unavailable"}},
    {"type": "close", "reset": true},
    {"type": "json", "body": {"ok": true}}
  ]
}
```

### Response keys

Each response is a JSON object with these keys. All of them are
optional.

| Key | Applies to | Default | Meaning |
|---|---|---|---|
| `type` | All | `"json"` | `json`, `text`, `raw`, or `close` |
| `status` | `json`, `text`, `raw` | `200` | Status code |
| `headers` | `json`, `text`, `raw` | none | Extra response headers |
| `body` | `json`, `text`, `raw` | `null` for `json`, empty otherwise | Response body; its meaning depends on `type` |
| `encoding` | `raw` | `"utf-8"` | `"base64"` to decode `body` from base64 |
| `reset` | `close` | `false` | `true` for an abortive TCP close |
| `delay` | `close` | `0` | Seconds to wait before closing |

`lstub` ignores keys that don't apply to the response's type, and any
key not in this table.

`headers` is an object of header names to values. To send a header
more than once, such as `Set-Cookie`, use a list of `[name, value]`
pairs instead:

```json
{
  "response": {
    "type": "text",
    "body": "signed in",
    "headers": [["Set-Cookie", "a=1"], ["Set-Cookie", "b=2"]]
  }
}
```

A header you set replaces the default header of the same name, compared
case-insensitively. For example, `"Content-Type": "application/xml"`
replaces the `application/json` default of a `json` response.

### Response types

`json`
:   `body` is any JSON value, which `lstub` serializes and sends.
    `lstub` adds `Content-Type: application/json` and
    `Content-Length`. A missing `body` sends `null`.

`text`
:   `body` is a string, sent as UTF-8. `lstub` adds
    `Content-Type: text/plain; charset=utf-8` and `Content-Length`. A
    missing `body` sends an empty body. A number or other non-string
    `body` is converted to a string with Python's `str()`, so `0`
    sends `0`.

`raw`
:   `body` is a string, sent as UTF-8 bytes, or decoded from base64
    when `encoding` is `"base64"`. Any other `encoding` value is
    treated as UTF-8. `lstub` adds only `Content-Length`, so set
    `Content-Type` yourself. A missing `body` sends an empty body. A
    non-string `body` raises an error.

`close`
:   `lstub` reads the whole request, sends nothing, and closes the
    connection. curl reports `(52) Empty reply from server`. With
    `"reset": true`, `lstub` closes with a TCP reset instead, and curl
    reports `(56) Recv failure: Connection reset by peer`. `delay`
    holds the connection open for that many seconds before closing.

Base64 lets you send bytes that aren't valid UTF-8, such as a gzip
body or an image:

```json
{
  "response": {
    "type": "raw",
    "body": "H4sIAAAAAAACE8tIzcnJBwCGphA2BQAAAA==",
    "encoding": "base64",
    "headers": {
      "Content-Type": "text/plain",
      "Content-Encoding": "gzip"
    }
  }
}
```

??? note "Config file errors"

    `lstub` loads the config file before it starts listening and exits
    with a traceback if the file is invalid. The last line names the
    problem. These are the common errors:

    | Error | Cause |
    |---|---|
    | `FileNotFoundError` | The `--config-file` path doesn't exist |
    | `json.decoder.JSONDecodeError` | The file isn't valid JSON |
    | `Config must have either 'response' or 'responses' key` | Neither top-level key is present |
    | `Unknown response type: ...` | `type` isn't `json`, `text`, `raw`, or `close` |
    | `base64 body must be a string` | A `raw` response with `"encoding": "base64"` has a non-string `body` |
    | `Invalid body type for raw response: ...` | A `raw` response has a non-string `body` |
    | `Invalid reset value for close response: ...` | `reset` isn't `true` or `false` |
    | `delay must be non-negative` | `delay` is negative |
    | `could not convert string to float: ...` | `delay` isn't a number |
    | `AttributeError: ... has no attribute 'get'` | A `response` value or `responses` entry isn't a JSON object |

    Forward mode doesn't read the config file, so it starts even when
    the file is invalid.

## Stub an AWS CLI call

The AWS CLI reads the same environment variables as curl. This config
file returns a fixed table list to the DynamoDB `ListTables` call:

```json
{
  "response": {
    "type": "json",
    "body": {"TableNames": ["orders", "users"]},
    "headers": {"Content-Type": "application/x-amz-json-1.0"}
  }
}
```

Save it as `tables.json` and start `lstub` with it:

```sh
lstub --mode intercept --ca-dir ./lstub-ca --config-file tables.json
```

In the second terminal, after pasting the `export` lines:

```console
$ aws dynamodb list-tables --region us-east-1
{
    "TableNames": [
        "orders",
        "users"
    ]
}
```

The AWS CLI still signs the request, so it needs credentials. Any
values work, for example `AWS_ACCESS_KEY_ID=testing` and
`AWS_SECRET_ACCESS_KEY=testing`. `lstub` prints the request with its
`X-Amz-Target: DynamoDB_20120810.ListTables` header.

## Save traffic to a file

`--output FILE` (or `-o`) appends each completed exchange (a request
paired with its response, or with no response if the connection closed
first) to `FILE` as a JSON Lines record. `lstub` flushes after every
line so you can inspect the file while it runs, and flushes any
completed exchanges on shutdown.

This command serves the retry sequence from the previous section and
saves the traffic:

```sh
lstub --mode intercept --ca-dir ./lstub-ca -f retry.json -o traffic.jsonl
```

curl's `--retry-all-errors` makes it retry the `503` and the reset
connection:

```console
$ curl -sS -o /dev/null -w "%{http_code}\n" \
    --retry 2 --retry-all-errors --retry-delay 1 \
    https://api.example.com/status
200
```

The file has one line per attempt:

```console
$ jq -c '{path: .request.path, status: .response.status, closed: .closed.reason}' traffic.jsonl
{"path":"/status","status":503,"closed":null}
{"path":"/status","status":null,"closed":"close_response"}
{"path":"/status","status":200,"closed":null}
```

The second attempt has no response, and its `closed` object records
why the connection closed. `close_response` means a `close` entry in
the config file closed it. In forward and intercept mode, `path` holds
only the path. The host is in the request's `Host` header.

The lines use the same format as localstub's Python recording
functions.
[Save traffic to a JSON Lines file](guide/inspecting-requests.md#save-traffic-to-a-json-lines-file)
describes every field.

## Console output

`lstub` prints every exchange to the terminal as a `REQUEST` block and,
if there was one, a `RESPONSE` block with the status code. Each block
shows the bytes as they crossed the connection, decoded as UTF-8:
request line or status line, headers, and the whole body. JSON and XML
bodies are syntax-highlighted.

`--log-level` controls the log messages printed between those blocks,
not the blocks themselves. At the default level, `DEBUG`, the proxy
logs a hex dump of each client's `CONNECT` request, and in forward mode
of every request and response it relays. Pass
`--log-level INFO` to hide the hex dumps and keep warnings, such as a
failed upstream connection or a client that rejected the CA.

## Options

| Option | Default | Description |
|---|---|---|
| `-h`, `--help` | | Print usage and exit. |
| `-m`, `--mode MODE` | `forward` | `forward`, `intercept`, or `http-proxy`. See [Modes](#modes). |
| `-p`, `--port PORT` | `8888` | Port to listen on. `lstub` always listens on `127.0.0.1`. `0` picks a free port, shown in the banner. |
| `-f`, `--config-file FILE` | none | JSON file of responses. Used by `intercept` and `http-proxy`; ignored by `forward`. See [Response config file](#response-config-file). |
| `-o`, `--output FILE` | none | Append each exchange to `FILE` as a JSON line. See [Save traffic to a file](#save-traffic-to-a-file). |
| `--ca-dir DIR` | temporary files | Directory to load the CA from, or to create it in. Used by `forward` and `intercept`. |
| `--log-level LEVEL` | `DEBUG` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL`. |
| `--keep-alive-timeout SECONDS` | wait forever | Close a client connection that sends no new request for this many seconds after a response. Accepts fractions. Must be 0 or more; `0` closes the connection after every response. `intercept` and `http-proxy` only. |
| `--max-requests-per-connection N` | unlimited | Close a client connection after `N` responses. The last response carries `Connection: close`. Must be 1 or more. `intercept` and `http-proxy` only. |
| `--max-recorded-body-bytes N` | keep all | Keep only the first `N` bytes of each request body in the console output and the `--output` file. `lstub` still reads the whole body. Must be 0 or more. Needs `intercept`, or `http-proxy` with `--config-file`. |
| `--write-chunk-size N` | one write | Send each stub response body in writes of at most `N` bytes, which lowers CPU use for large bodies over TLS. Must be 1 or more. Needs `intercept`, or `http-proxy` with `--config-file`. |

Passing `--max-recorded-body-bytes` or `--write-chunk-size` in
`forward` mode (or in `http-proxy` mode without `--config-file`) exits
with an error such as
`--write-chunk-size needs a stub server: use --mode intercept, or --mode http-proxy with --config-file`.
If a keep-alive option is out of range, `lstub` exits with a traceback
that ends in `ValueError: timeout must be non-negative or None` or
`ValueError: max_requests must be at least 1 or None`. Forward mode
ignores both options, so it doesn't check their values.
The keep-alive options control the connection between the client and
`lstub`. [Test connection reuse and keep-alive](guide/connections.md)
describes the same settings in the Python API, and
[Test large uploads and run benchmarks](guide/large-bodies.md) covers
the body size and write size settings.

??? note "Slow uploads in intercept mode"

    In intercept mode, `lstub` doesn't answer `Expect: 100-continue`.
    curl sends that header for large uploads and waits one second for a
    `100 Continue` before sending the body anyway, so each large upload
    takes a second longer. To skip the wait, remove the
    header with `-H "Expect:"`. `http-proxy` mode does answer the
    header.

## Common issues

- curl reports `SSL certificate problem` or another client reports
  `CERTIFICATE_VERIFY_FAILED`: the client doesn't trust `lstub`'s CA.
  Paste the `export` lines from the current run, or use `--ca-dir` so
  the CA survives restarts.
- A request never appears in the `lstub` terminal: the URL is
  `http://`, and the exports route only HTTPS. Use `http-proxy` mode
  for plain HTTP.
- An HTTPS request through `http-proxy` mode fails its TLS handshake:
  that mode doesn't open tunnels. Use `intercept` or `forward` mode.
- Every request gets `{}`: in `intercept` mode, no `--config-file` was
  given, or a `responses` list has run out.
- `lstub` exits with `address already in use`: another process holds
  the port. Pass a different `--port`.

[Troubleshooting](troubleshooting.md) lists more problems and fixes.

## Related pages

- [Test HTTPS clients with the TLS proxy](guide/https.md): run the same
  proxy from a Python test and configure each client.
- [Record and modify real traffic](guide/real-traffic.md):
  forward traffic to real hosts from Python and change responses on
  the way back.
- [Inspect the requests your client sent](guide/inspecting-requests.md):
  assert on recorded requests and read JSON Lines traffic files.
