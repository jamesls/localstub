from __future__ import annotations

import asyncio
import json
import socket
import struct
from typing import Self

import pytest

from localstub.http.client import HTTPClientError
from localstub.http.clients.asyncio import AsyncioClient
from localstub.http.headers import Headers
from localstub.http.request import HTTPRequest
from localstub.http.responsespec import HTTPResponse
from localstub.middleware import (
    CloseConnection,
    CloseDuringRequest,
    HeaderContext,
    HeaderDecision,
    HeaderNext,
    ResponderContext,
)
from localstub.server import AsyncHTTPTestServer

# Larger than the loopback socket buffers, so a client sending it is
# still writing when the upstream answers or resets.
LARGE_BODY = b"x" * (32 * 1024 * 1024)


class OneShotServer:
    """Server speaking canned response bytes for one connection."""

    def __init__(self, response_bytes: bytes) -> None:
        self._response_bytes = response_bytes
        self._server: asyncio.Server | None = None
        self.port: int = 0
        self.received: bytes = b""

    async def __aenter__(self) -> Self:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object):
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _handle(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = await reader.read(1024)
            if not chunk:
                break
            data += chunk
        self.received = data
        writer.write(self._response_bytes)
        await writer.drain()
        writer.close()


def _unused_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
    return port


@pytest.mark.asyncio
async def test_get_exchange_against_test_server() -> None:
    async with AsyncHTTPTestServer() as server:
        server.set_json_response({"ok": True})
        async with AsyncioClient() as client:
            response = await client.send(
                HTTPRequest(
                    method="GET",
                    target=f"http://{server.host}:{server.port}/items?x=1",
                )
            )

        assert response.status == 200
        assert isinstance(response.body, bytes)
        assert json.loads(response.body) == {"ok": True}
        assert server.last_request is not None
        assert server.last_request.method == "GET"
        assert server.last_request.target == "/items?x=1"
        host = server.last_request.headers["Host"]
        assert host == f"{server.host}:{server.port}"


@pytest.mark.asyncio
async def test_post_body_gets_content_length_framing() -> None:
    async with AsyncHTTPTestServer() as server:
        server.set_json_response({})
        body = b"hello upstream"

        async with AsyncioClient() as client:
            response = await client.send(
                HTTPRequest(
                    method="POST",
                    target=f"http://{server.host}:{server.port}/upload",
                    headers=Headers.from_items([("X-Custom", "value")]),
                    body=body,
                )
            )

        assert response.status == 200
        assert server.last_request is not None
        assert server.last_request.body == body
        content_length = server.last_request.headers["Content-Length"]
        assert content_length == str(len(body))
        assert server.last_request.headers["X-Custom"] == "value"


@pytest.mark.asyncio
async def test_preserves_obs_text_request_and_response_headers() -> None:
    wire = (
        b"HTTP/1.1 200 OK\r\n"
        b"X-Response-Obs: \x80\xff\r\n"
        b"Content-Length: 0\r\n"
        b"\r\n"
    )
    async with OneShotServer(wire) as upstream, AsyncioClient() as client:
        response = await client.send(
            HTTPRequest(
                method="GET",
                target=f"http://127.0.0.1:{upstream.port}/",
                headers=Headers.from_raw_items([
                    (b"X-Request-Obs", b"\x80\xff")
                ]),
            )
        )

    assert b"X-Request-Obs: \x80\xff\r\n" in upstream.received
    assert isinstance(response.headers["X-Response-Obs"], str)
    assert (b"X-Response-Obs", b"\x80\xff") in response.headers.raw


@pytest.mark.asyncio
async def test_request_carries_no_connection_header() -> None:
    async with AsyncHTTPTestServer() as server:
        server.set_json_response({})

        async with AsyncioClient() as client:
            await client.send(
                HTTPRequest(
                    method="GET",
                    target=f"http://{server.host}:{server.port}/",
                )
            )

        assert server.last_request is not None
        assert "Connection" not in server.last_request.headers


@pytest.mark.asyncio
async def test_parses_chunked_response_body() -> None:
    wire = (
        b"HTTP/1.1 200 OK\r\n"
        b"Transfer-Encoding: chunked\r\n"
        b"\r\n"
        b"4\r\nwiki\r\n5\r\npedia\r\n0\r\n\r\n"
    )
    async with OneShotServer(wire) as upstream, AsyncioClient() as client:
        response = await client.send(
            HTTPRequest(
                method="GET",
                target=f"http://127.0.0.1:{upstream.port}/",
            )
        )

    assert response.status == 200
    assert response.body == b"wikipedia"


@pytest.mark.asyncio
async def test_parses_close_delimited_response_body() -> None:
    wire = b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n\r\nuntil close"
    async with OneShotServer(wire) as upstream, AsyncioClient() as client:
        response = await client.send(
            HTTPRequest(
                method="GET",
                target=f"http://127.0.0.1:{upstream.port}/",
            )
        )

    assert response.status == 200
    assert response.body == b"until close"


@pytest.mark.asyncio
async def test_head_response_with_content_length_does_not_hang() -> None:
    wire = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n"
    async with (
        OneShotServer(wire) as upstream,
        AsyncioClient(read_timeout=5.0) as client,
    ):
        response = await client.send(
            HTTPRequest(
                method="HEAD",
                target=f"http://127.0.0.1:{upstream.port}/",
            )
        )

    assert response.status == 200
    assert response.body == b""
    assert response.headers["Content-Length"] == "5"


@pytest.mark.asyncio
async def test_preserves_duplicate_response_headers() -> None:
    wire = (
        b"HTTP/1.1 200 OK\r\n"
        b"Set-Cookie: a=1\r\n"
        b"Set-Cookie: b=2\r\n"
        b"Content-Length: 0\r\n"
        b"\r\n"
    )
    async with OneShotServer(wire) as upstream, AsyncioClient() as client:
        response = await client.send(
            HTTPRequest(
                method="GET",
                target=f"http://127.0.0.1:{upstream.port}/",
            )
        )

    assert response.headers.get_all("Set-Cookie") == ["a=1", "b=2"]


@pytest.mark.asyncio
async def test_skips_interim_responses_until_final() -> None:
    wire = (
        b"HTTP/1.1 100 Continue\r\n\r\n"
        b"HTTP/1.1 200 OK\r\n"
        b"Content-Length: 4\r\n"
        b"\r\n"
        b"done"
    )
    async with OneShotServer(wire) as upstream, AsyncioClient() as client:
        response = await client.send(
            HTTPRequest(
                method="POST",
                target=f"http://127.0.0.1:{upstream.port}/",
                body=b"",
            )
        )

    assert response.status == 200
    assert response.body == b"done"


@pytest.mark.asyncio
async def test_read_timeout_raises_client_error() -> None:
    accepted: list[asyncio.StreamWriter] = []

    def _accept_silently(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        accepted.append(writer)

    silent_server = await asyncio.start_server(
        _accept_silently, "127.0.0.1", 0
    )
    port = silent_server.sockets[0].getsockname()[1]

    try:
        async with AsyncioClient(read_timeout=0.05) as client:
            with pytest.raises(HTTPClientError) as exc_info:
                await client.send(
                    HTTPRequest(
                        method="GET", target=f"http://127.0.0.1:{port}/"
                    )
                )
    finally:
        for writer in accepted:
            writer.close()
        silent_server.close()
        await silent_server.wait_closed()

    assert f"exchange with 127.0.0.1:{port} failed" in str(exc_info.value)


@pytest.mark.asyncio
async def test_connection_refused_raises_client_error() -> None:
    port = _unused_port()

    async with AsyncioClient() as client:
        with pytest.raises(HTTPClientError) as exc_info:
            await client.send(
                HTTPRequest(method="GET", target=f"http://127.0.0.1:{port}/")
            )

    assert f"failed to connect to 127.0.0.1:{port}" in str(exc_info.value)


@pytest.mark.asyncio
async def test_non_absolute_target_raises_client_error() -> None:
    async with AsyncioClient() as client:
        with pytest.raises(HTTPClientError) as exc_info:
            await client.send(HTTPRequest(method="GET", target="/relative"))

    assert "not absolute-form" in str(exc_info.value)


@pytest.mark.asyncio
async def test_unparseable_response_raises_client_error() -> None:
    async with (
        OneShotServer(b"not http at all\r\n\r\n") as upstream,
        AsyncioClient() as client,
    ):
        with pytest.raises(HTTPClientError) as exc_info:
            await client.send(
                HTTPRequest(
                    method="GET",
                    target=f"http://127.0.0.1:{upstream.port}/",
                )
            )

    assert "failed to parse upstream response" in str(exc_info.value)


@pytest.mark.asyncio
async def test_send_after_aclose_raises_runtime_error() -> None:
    client = AsyncioClient()
    await client.aclose()

    with pytest.raises(RuntimeError):
        await client.send(
            HTTPRequest(method="GET", target="http://127.0.0.1:1/")
        )


@pytest.mark.asyncio
async def test_context_manager_closes_client() -> None:
    async with AsyncioClient() as client:
        pass

    with pytest.raises(RuntimeError):
        await client.send(
            HTTPRequest(method="GET", target="http://127.0.0.1:1/")
        )


@pytest.mark.parametrize("reset", [False, True], ids=["close", "reset"])
@pytest.mark.asyncio
async def test_resends_get_when_reused_connection_closes_unanswered(
    reset: bool,
) -> None:
    async with AsyncHTTPTestServer() as server, AsyncioClient() as client:
        server.set_response_sequence([
            HTTPResponse.text("first"),
            CloseConnection(reset=reset),
            HTTPResponse.text("resent"),
        ])
        await client.send(HTTPRequest(method="GET", target=server.url))
        response = await client.send(
            HTTPRequest(method="GET", target=server.url)
        )

    assert response.body == b"resent"
    first, unanswered, resent = server.requests
    assert unanswered.client == first.client
    assert resent.client != unanswered.client


@pytest.mark.asyncio
async def test_resends_put_when_reused_connection_resets_mid_upload() -> None:
    header_calls = 0

    async def reset_second_request(
        ctx: HeaderContext, call_next: HeaderNext
    ) -> HeaderDecision:
        nonlocal header_calls
        header_calls += 1
        if header_calls == 2:
            return CloseDuringRequest(reset=True)
        return await call_next()

    async with AsyncHTTPTestServer() as server, AsyncioClient() as client:
        server.use_headers(reset_second_request)
        await client.send(HTTPRequest(method="GET", target=server.url))
        response = await client.send(
            HTTPRequest(method="PUT", target=server.url, body=LARGE_BODY)
        )

    assert response.status == 200
    first, unanswered, resent = server.requests
    assert unanswered.client == first.client
    assert resent.client != unanswered.client
    assert resent.body == LARGE_BODY


@pytest.mark.asyncio
async def test_does_not_resend_post_when_reused_connection_closes() -> None:
    async with AsyncHTTPTestServer() as server, AsyncioClient() as client:
        server.set_response_sequence([
            HTTPResponse.text("first"),
            CloseConnection(),
        ])
        await client.send(HTTPRequest(method="GET", target=server.url))
        with pytest.raises(HTTPClientError) as exc_info:
            await client.send(
                HTTPRequest(method="POST", target=server.url, body=b"x")
            )

    assert "closed the connection without responding" in str(exc_info.value)
    assert len(server.requests) == 2


@pytest.mark.asyncio
async def test_does_not_resend_when_new_connection_closes() -> None:
    async with AsyncHTTPTestServer() as server, AsyncioClient() as client:
        server.set_response_sequence([CloseConnection()])
        with pytest.raises(HTTPClientError):
            await client.send(HTTPRequest(method="GET", target=server.url))

    assert len(server.requests) == 1


@pytest.mark.asyncio
async def test_resent_request_left_unanswered_raises_client_error() -> None:
    async with AsyncHTTPTestServer() as server, AsyncioClient() as client:
        server.set_response_sequence([
            HTTPResponse.text("first"),
            CloseConnection(),
            CloseConnection(),
        ])
        await client.send(HTTPRequest(method="GET", target=server.url))
        with pytest.raises(HTTPClientError):
            await client.send(HTTPRequest(method="GET", target=server.url))

    assert len(server.requests) == 3


@pytest.mark.asyncio
async def test_does_not_resend_after_interim_response() -> None:
    header_calls = 0

    async def continue_then_close_second_request(
        ctx: HeaderContext, call_next: HeaderNext
    ) -> HeaderDecision:
        nonlocal header_calls
        header_calls += 1
        if header_calls == 2:
            await ctx.send(HTTPResponse(status=100))
            return CloseDuringRequest()
        return await call_next()

    async with AsyncHTTPTestServer() as server, AsyncioClient() as client:
        server.use_headers(continue_then_close_second_request)
        await client.send(HTTPRequest(method="GET", target=server.url))
        with pytest.raises(HTTPClientError) as exc_info:
            await client.send(HTTPRequest(method="GET", target=server.url))

    assert "failed to parse upstream response" in str(exc_info.value)
    assert len(server.requests) == 2


@pytest.mark.asyncio
async def test_send_resend_after_stale_reuse_skips_idle_connections() -> None:
    # Two idle connections that the upstream closes as soon as they
    # carry another request, as after a keep-alive timeout hit both.
    both_open = asyncio.Barrier(2)
    seen_clients: set[tuple[str, int] | None] = set()

    async def close_reused_connections(
        ctx: ResponderContext,
    ) -> HTTPResponse | CloseConnection:
        client = ctx.request.client
        if client in seen_clients:
            return CloseConnection()
        seen_clients.add(client)
        if len(seen_clients) <= 2:
            await both_open.wait()
        return HTTPResponse.text("ok")

    async with AsyncHTTPTestServer() as server, AsyncioClient() as client:
        server.handler = close_reused_connections
        await asyncio.gather(
            client.send(HTTPRequest(method="GET", target=server.url)),
            client.send(HTTPRequest(method="GET", target=server.url)),
        )
        response = await client.send(
            HTTPRequest(method="GET", target=server.url)
        )

    assert response.body == b"ok"
    assert len(server.requests) == 4
    *earlier, resent = server.requests
    assert resent.client not in {request.client for request in earlier}


class EarlyResponseServer:
    """Answers a request with a body before reading the body.

    GET is answered normally so the client pools the connection.  For
    any other method the server writes *response* right after the
    request headers.  With *reset_after_body_bytes*, it then reads that
    much of the body and resets the connection; otherwise it stops
    reading and holds the connection until the server exits.

    Reading the body before the reset orders the reset after the
    client has read the response, without relying on timing.  The
    response is waiting in the client's socket before the server reads
    any body, and the server shares the client's event loop.  asyncio
    receives at most 256 KiB per read, so reading megabytes takes many
    loop iterations, and the first of them delivers the response to
    the client.
    """

    def __init__(
        self, response: bytes, *, reset_after_body_bytes: int | None = None
    ) -> None:
        self._response = response
        self._reset_after_body_bytes = reset_after_body_bytes
        self._server: asyncio.Server | None = None
        self._exiting = asyncio.Event()
        self.request_heads: list[bytes] = []
        self.url = ""

    async def __aenter__(self) -> Self:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        port = self._server.sockets[0].getsockname()[1]
        self.url = f"http://127.0.0.1:{port}/"
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        self._exiting.set()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _handle(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        while True:
            head = await reader.readuntil(b"\r\n\r\n")
            self.request_heads.append(head)
            if not head.startswith(b"GET "):
                break
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
            await writer.drain()
        writer.write(self._response)
        await writer.drain()
        if self._reset_after_body_bytes is None:
            await self._exiting.wait()
            await reader.read()
            writer.close()
            return
        await reader.readexactly(self._reset_after_body_bytes)
        sock = writer.get_extra_info("socket")
        sock.setsockopt(
            socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
        )
        writer.transport.abort()


@pytest.mark.asyncio
async def test_send_with_early_response_returns_it_mid_upload() -> None:
    wire = b"HTTP/1.1 413 Content Too Large\r\nContent-Length: 0\r\n\r\n"
    # The upstream exits first, so it stops holding the connection
    # before the client waits for the connection to close.
    async with (
        AsyncioClient(read_timeout=2.0) as client,
        EarlyResponseServer(wire) as upstream,
    ):
        await client.send(HTTPRequest(method="GET", target=upstream.url))
        response = await client.send(
            HTTPRequest(method="PUT", target=upstream.url, body=LARGE_BODY)
        )

    assert response.status == 413
    assert len(upstream.request_heads) == 2


@pytest.mark.asyncio
async def test_send_put_answered_before_reset_is_not_resent() -> None:
    # A truncated response, so the client is still reading it when
    # the reset arrives mid-upload.
    wire = b"HTTP/1.1 413 Content Too Large\r\nContent-Length: 10\r\n\r\npart"
    async with (
        AsyncioClient(read_timeout=2.0) as client,
        EarlyResponseServer(
            wire, reset_after_body_bytes=len(LARGE_BODY) // 8
        ) as upstream,
    ):
        await client.send(HTTPRequest(method="GET", target=upstream.url))
        with pytest.raises(HTTPClientError) as exc_info:
            await client.send(
                HTTPRequest(method="PUT", target=upstream.url, body=LARGE_BODY)
            )

    assert "failed to parse upstream response" in str(exc_info.value)
    assert len(upstream.request_heads) == 2
