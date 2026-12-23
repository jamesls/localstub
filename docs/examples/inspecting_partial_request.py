"""Inspect an upload the server stopped reading partway through."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, close_during_request


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        # Read 4 bytes of the first request body, then close.
        server.use_headers(close_during_request(after_body_bytes=4, times=1))

        try:
            await client.put(f"{server.url}upload", content=b"0123456789")
        except httpx.TransportError:
            pass
        else:
            raise AssertionError("expected the upload to fail")

        # A second attempt reads the whole body.
        response = await client.put(
            f"{server.url}upload", content=b"0123456789"
        )
        assert response.status_code == 200

        # Both attempts are recorded. The first stopped short.
        first, second = server.requests
        assert not first.body_complete
        assert first.body == b"0123"
        assert first.headers["content-length"] == "10"
        assert second.body_complete
        assert second.body == b"0123456789"

        # The first exchange has no response, only a close event.
        exchange = server.exchanges[0]
        assert exchange.response is None
        assert exchange.closed is not None
        assert exchange.closed.reason == "request_read"


if __name__ == "__main__":
    asyncio.run(main())
