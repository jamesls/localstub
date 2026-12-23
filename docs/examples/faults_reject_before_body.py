"""Close the connection after the request headers, before the body."""

import asyncio

import httpx

from localstub import (
    AsyncHTTPTestServer,
    HeaderContext,
    HeaderDecision,
    HeaderNext,
)


async def close_uploads(
    ctx: HeaderContext, call_next: HeaderNext
) -> HeaderDecision:
    # Header middleware runs once the headers are parsed, before the
    # server consumes any body bytes.  False closes the connection.
    if ctx.headers.method == "PUT":
        return False
    return await call_next()


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.use_headers(close_uploads)

        try:
            await client.put(f"{server.url}upload", content=b"x" * 1000)
        except httpx.TransportError:
            pass
        else:
            raise AssertionError("expected the upload to fail")

        # The server records the request with the body it read: none.
        request = await server.next_request(timeout=5)
        assert request.method == "PUT"
        assert request.body_complete is False
        assert request.body == b""

        closed = await server.next_closed_connection(timeout=5)
        assert closed.reason == "request_read"
        assert closed.phase == "request_body"

        # Other requests still get the default response.
        response = await client.get(server.url)
        assert response.status_code == 200


if __name__ == "__main__":
    asyncio.run(main())
