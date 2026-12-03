from __future__ import annotations

import asyncio
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest
from pytest_codspeed import BenchmarkFixture

from localstub import AsyncHTTPTestServer, AsyncTLSInterceptProxy, HTTPResponse
from localstub.handlers import handle_expect_header

# An S3 SDK uploading small objects through the TLS intercept proxy: one
# PutObject at a time on a keep-alive connection, each with
# ``Expect: 100-continue`` and a small XML response.  The client runs in
# its own process, as a real SDK would, so the measurement covers only
# the proxy and server on this process's event loop.
CLIENT_SCRIPT = Path(__file__).with_name("tls_client.py")
PUT_RESPONSE_BODY = (
    b'<?xml version="1.0" encoding="UTF-8"?>\n<PutObjectOutput/>'
)
REQUESTS_PER_SAMPLE = 20

type Client = asyncio.subprocess.Process


async def start_client(proxy: AsyncTLSInterceptProxy) -> Client:
    host, port = proxy.address
    client = await asyncio.create_subprocess_exec(
        sys.executable,
        str(CLIENT_SCRIPT),
        host,
        str(port),
        str(proxy.ca.ca_pem_path()),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
    )
    assert client.stdout is not None
    # The tunnel and TLS handshake finish before any sample starts.
    assert await client.stdout.readline() == b"connected\n"
    return client


async def stop_client(client: Client) -> None:
    assert client.stdin is not None
    client.stdin.close()
    assert await client.wait() == 0


async def put_objects(client: Client, count: int) -> bytes:
    assert client.stdin is not None and client.stdout is not None
    client.stdin.write(b"%d\n" % count)
    return await client.stdout.readline()


@pytest.fixture
def tls_proxy_client(loop: asyncio.AbstractEventLoop) -> Iterator[Client]:
    server = AsyncHTTPTestServer()
    server.set_request_headers_handler(handle_expect_header)
    server.set_default_response(
        HTTPResponse.raw(
            PUT_RESPONSE_BODY,
            status=200,
            headers={"Content-Type": "application/xml"},
        )
    )
    proxy = AsyncTLSInterceptProxy(server=server)
    loop.run_until_complete(server.start())
    loop.run_until_complete(proxy.start())
    client = loop.run_until_complete(start_client(proxy))
    try:
        yield client
    finally:
        loop.run_until_complete(stop_client(client))
        loop.run_until_complete(proxy.aclose())
        loop.run_until_complete(server.aclose())


def test_tls_proxy_put_small_objects(
    benchmark: BenchmarkFixture,
    loop: asyncio.AbstractEventLoop,
    tls_proxy_client: Client,
) -> None:
    def put_many() -> bytes:
        return loop.run_until_complete(
            put_objects(tls_proxy_client, REQUESTS_PER_SAMPLE)
        )

    assert benchmark(put_many) == b"HTTP/1.1 200 OK\n"
