# Test HTTPS clients with the TLS proxy

`AsyncTLSInterceptProxy` lets you test an HTTPS client against a local
stub server without changing the client's code or target hostname.
Configure the client to use the proxy and trust its certificate
authority (CA); the client still calls `https://api.example.com/...`,
while your stub server handles the decrypted request. See
[Per-client settings](#per-client-settings) for requests, boto3, curl,
and Java setup alongside the httpx examples.

## Minimal example

```python
--8<-- "examples/tls_intercept.py"
```

`AsyncTLSInterceptProxy(server=server)` starts an HTTPS proxy on
`127.0.0.1`, on a free port the operating system picks.
`proxy.endpoint_url` is its URL, such as `http://127.0.0.1:54321`. The
client trusts `proxy.ca.ca_pem_path()`, a PEM file holding the proxy's
CA certificate. The request for `https://api.example.test/widgets`
reaches the stub server, which returns the JSON response and records
the request like any other.

The hostname doesn't have to exist. The clients on this page send the
hostname to the proxy in the `CONNECT` request instead of resolving it,
so a test can use a `.test` name or the real hostname of the service
the client talks to.

## Intercept mode

In intercept mode, the proxy decrypts the client's HTTPS traffic and
hands each request to your stub server instead of the real host. The
client opens a tunnel with `CONNECT api.example.test:443`, and the
proxy answers `200 Connection Established`. The proxy then completes
the TLS handshake with a certificate for `api.example.test`, signed by
its CA. From there the stub server reads plain HTTP from the tunnel,
picks a response, and records the request as it would for a plain-HTTP
client.

Intercept mode is the default (`default_mode="intercept"`). Every
tunnel goes to the same stub server, whatever host and port the client
asked for. The `Host` header keeps the name and any non-default port
the client sent, so a handler can tell hosts apart. To relay traffic to
the real host instead, use forward mode, described in
[Record and modify real traffic](real-traffic.md).

The CA issues a certificate the first time a client connects to a host
and reuses it for later connections to that host, for up to the 128
most recently used hosts. The proxy offers only HTTP/1.1 during TLS
protocol negotiation (ALPN), so a client that prefers HTTP/2 falls back
to HTTP/1.1.

The proxy speaks plain HTTP to accept `CONNECT`, so its URL starts with
`http://` even though the traffic inside the tunnel is HTTPS. It
accepts only `CONNECT`: a client that sends a plain `http://` request
to the proxy gets `400 Bad Request`, and the stub server never sees it.

## Configure the client in code

A client needs two settings: the proxy URL for HTTPS requests, and a CA
bundle that includes the proxy's CA. With httpx:

```python
verify = ssl.create_default_context(cafile=str(proxy.ca.ca_pem_path()))
client = httpx.AsyncClient(proxy=proxy.endpoint_url, verify=verify)
```

`proxy.endpoint_url` and `proxy.address` (a `(host, port)` tuple)
raise `RuntimeError` until the proxy has started, so read them inside
the `async with` block.

## Configure the client with environment variables

`proxy.client_env_vars()` returns the environment variables that route
an unmodified client's HTTPS traffic through the proxy. Use it when you
test a client you can't or don't want to configure in code, such as a
CLI tool or a library deep inside the code under test. The values it
returns:

| Variable | Value | Read by |
|---|---|---|
| `HTTPS_PROXY`, `https_proxy` | `proxy.endpoint_url` | Most clients, including curl, urllib, requests, botocore, httpx |
| `NO_PROXY`, `no_proxy` | empty | The same clients |
| `SSL_CERT_FILE` | CA PEM path | OpenSSL-based clients, including Python's `ssl` module and httpx |
| `REQUESTS_CA_BUNDLE` | CA PEM path | requests |
| `CURL_CA_BUNDLE` | CA PEM path | curl |
| `AWS_CA_BUNDLE` | CA PEM path | botocore, boto3, and the AWS CLI |

The proxy variable is set in both cases because curl, Python's urllib
(and so requests and botocore), and httpx use `https_proxy` over
`HTTPS_PROXY` when both are set. If your environment already sets
`https_proxy`, setting only `HTTPS_PROXY` would leave the client on the
old proxy.

`NO_PROXY` and `no_proxy` are set empty so that an inherited exclusion
can't send a host around the proxy. With these variables, every HTTPS
request the client makes goes to the stub server.

This example runs a client in a child process with the variables added
to its environment. The client script has no proxy or CA settings of
its own:

```python
--8<-- "examples/https_env_vars.py"
```

In a pytest test, set the variables in the test process with the
`monkeypatch` fixture, then create the client:

```python
for name, value in proxy.client_env_vars().items():
    monkeypatch.setenv(name, value)
```

`client_env_vars()` returns a new dict each time, so you can add or
remove entries before you use it. It raises `RuntimeError` if the
proxy hasn't started.

??? note "Inherited `HTTP_PROXY`"

    `client_env_vars()` doesn't set `HTTP_PROXY`, so it doesn't change
    where plain-HTTP requests go. But clients apply `NO_PROXY` to
    every proxy. If the environment already has `HTTP_PROXY` set and
    relies on `NO_PROXY` to exclude local addresses, clearing
    `NO_PROXY` can send that client's plain-HTTP requests to the
    `HTTP_PROXY` server, including requests to a stub server's
    `http://127.0.0.1` URL. Remove `HTTP_PROXY` and `http_proxy` from
    the client's environment if that happens.

## Per-client settings

A synchronous client such as requests or boto3, called directly from
an async test, blocks the event loop that runs the proxy and the stub
server. Call it with
`asyncio.to_thread()`, as shown in
[Synchronous clients](test-suite-setup.md#synchronous-clients).

=== "httpx"

    ```python
    verify = ssl.create_default_context(cafile=str(proxy.ca.ca_pem_path()))
    async with httpx.AsyncClient(
        proxy=proxy.endpoint_url, verify=verify
    ) as client:
        response = await client.get("https://api.example.test/widgets")
    ```

    With environment variables, httpx reads `https_proxy`,
    `HTTPS_PROXY`, `NO_PROXY`, and `SSL_CERT_FILE`. It reads them when
    you create the client, so set them first.

=== "requests"

    ```python
    response = await asyncio.to_thread(
        requests.get,
        "https://api.example.test/widgets",
        proxies={"https": proxy.endpoint_url},
        verify=str(proxy.ca.ca_pem_path()),
    )
    ```

    With environment variables, requests reads `https_proxy`,
    `HTTPS_PROXY`, `NO_PROXY`, and `REQUESTS_CA_BUNDLE`.

=== "boto3"

    ```python
    from botocore.config import Config

    client = boto3.client(
        "dynamodb",
        region_name="us-east-1",
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
        verify=str(proxy.ca.ca_pem_path()),
        config=Config(proxies={"https": proxy.endpoint_url}),
    )
    tables = await asyncio.to_thread(client.list_tables)
    ```

    The request reaches the stub server with
    `Host: dynamodb.us-east-1.amazonaws.com`. Return a response body in
    the format the service uses, here JSON such as
    `{"TableNames": []}`.

    With environment variables, botocore reads `https_proxy`,
    `HTTPS_PROXY`, `NO_PROXY`, and `AWS_CA_BUNDLE`.

=== "curl"

    ```sh
    curl --proxy http://127.0.0.1:54321 \
      --cacert /path/to/localstub-ca.pem \
      https://api.example.test/widgets
    ```

    Use `proxy.endpoint_url` and `proxy.ca.ca_pem_path()` for the two
    values. With environment variables, curl reads `https_proxy`,
    `HTTPS_PROXY`, `NO_PROXY`, and `CURL_CA_BUNDLE`.

=== "Java"

    The JVM doesn't read the proxy environment variables. Set system
    properties instead, and use the PKCS#12 trust store at
    `proxy.ca.ca_pkcs12_path()`:

    ```sh
    java \
      -Dhttps.proxyHost=127.0.0.1 \
      -Dhttps.proxyPort=54321 \
      -Djavax.net.ssl.trustStore=/path/to/localstub-ca.p12 \
      -Djavax.net.ssl.trustStoreType=PKCS12 \
      -Djavax.net.ssl.trustStorePassword=changeit \
      -jar your-app.jar
    ```

    `proxy.address` gives the host and port. The trust store's password
    is `changeit` and it holds one certificate, with the alias
    `localstub`. `HttpURLConnection` and `java.net.http.HttpClient`
    both use these properties. The trust store replaces the JVM's
    default one, so the JVM trusts only localstub's CA.

## Reuse a CA across runs

By default, each proxy generates a new CA and writes its certificate to
temporary PEM and PKCS#12 files. That suits tests that configure the
client in code or through `client_env_vars()`. If you install the CA
in a trust store by hand, such as a Java keystore, a browser, or the
operating system's store, a new CA on every run means installing it
again each time.

`TLSProxyCA.from_directory(path)` keeps the CA in a directory. The
first call creates the directory if needed, generates a CA, and writes
`ca.pem` (the certificate), `ca.key` (the private key), and `ca.p12`
(the PKCS#12 trust store). Later calls load the same CA from those
files. Pass the result to the proxy with `ca=`:

```python
--8<-- "examples/https_ca_reuse.py"
```

The `lstub` command-line tool does the same with `--ca-dir`. It prints
the CA path and the `export` lines for `client_env_vars()` when it
starts:

```sh
lstub --mode intercept --ca-dir ~/.localstub-ca
```

Anyone who can read `ca.key` can issue certificates that a client
trusting `ca.pem` accepts for any host. When `from_directory()`
generates a CA, it makes `ca.key` readable only by its owner. Keep the
directory out of version control, and install `ca.pem` only in trust
stores used for testing.

??? note "CA directory errors"

    `from_directory()` loads the CA from whichever `.pem` and `.key`
    files the directory holds, so the files don't have to be named
    `ca.pem` and `ca.key`. It raises `ValueError` when:

    - the directory holds more than one `.pem` file or more than one
      `.key` file.
    - the directory holds a `.pem` file but no `.key` file, or the
      reverse. Generating a new CA could overwrite the remaining file,
      so it refuses. Restore the missing file, or remove the other one
      to generate a new CA.

    When it loads an existing CA without a `.p12` file next to the
    `.pem` file, it writes one with the same name and a `.p12`
    extension.

## Recorded traffic

The proxy records into the stub server's recorder, so tests assert on
intercepted traffic the same way as on plain-HTTP traffic.
`server.requests`, `server.last_request`, and `server.next_request()`
include every request that came through the proxy. The proxy also
exposes `next_request()`, `next_response()`, `next_exchange()`, and
`closed_connections`, which read from the same recorder.

The recorded `wire_raw_bytes` holds the decrypted HTTP bytes the
client sent inside the tunnel, starting with a request line such as
`GET /widgets HTTP/1.1`. The `CONNECT` request and the TLS records
aren't part of them. [Wire bytes](inspecting-requests.md#wire-bytes)
covers what they include.

A connection that fails before any HTTP request, such as a rejected
certificate or a non-`CONNECT` request to the proxy, adds no request
to the recording.

??? note "Rejected certificate"

    If the client doesn't trust the proxy's CA, the TLS handshake fails
    and the client raises its certificate error before it sends a
    request. httpx raises `httpx.ConnectError` with
    `[SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed: unable
    to get local issuer certificate`. curl exits with code 60,
    `SSL certificate problem: unable to get local issuer certificate`.

    The proxy logs a warning on the `localstub.tlsproxy` logger that
    names the host and the CA file the client should trust. When curl
    rejects the CA, the warning looks like this (one line, wrapped
    here):

    ```text
    WARNING:localstub.tlsproxy:TLS handshake from client failed for
    api.example.test:443; the client may have rejected the proxy CA
    (/tmp/localstub-ca-1a2b3c4d.pem) or closed the tunnel without
    starting TLS: SSLError(1, '[SSL: TLSV1_ALERT_UNKNOWN_CA] tlsv1
    alert unknown ca (_ssl.c:1000)')
    ```

    The error at the end depends on how the client gives up. curl
    sends a TLS alert, as shown. httpx resets the connection instead,
    which logs `ConnectionResetError()`. The stub server records no
    request in either case.

??? note "Proxy without a stub server"

    `AsyncTLSInterceptProxy()` with no `server` still accepts tunnels
    and completes the TLS handshake. In intercept mode, it then answers
    every tunnel with `502 Bad Gateway`.

## Common issues

- The client fails with `CERTIFICATE_VERIFY_FAILED` or curl exit code
  60. See
  [CERTIFICATE_VERIFY_FAILED through the proxy](../troubleshooting.md#certificate_verify_failed-through-the-proxy).
- The request goes to the real host or to another proxy. See
  [Client ignores HTTPS_PROXY](../troubleshooting.md#client-ignores-https_proxy).
- The client gets `400 Bad Request` from the proxy. See
  [400 Bad Request from the proxy](../troubleshooting.md#400-bad-request-from-the-proxy).

## Related pages

- [Record and modify real traffic](real-traffic.md): relay
  HTTPS traffic to the real host and record or alter it.
- [Run localstub from the command line](../cli.md): run the proxy outside Python
  and print the client environment.
- [Inspect the requests your client sent](inspecting-requests.md):
  assertions on recorded requests and wire bytes.
