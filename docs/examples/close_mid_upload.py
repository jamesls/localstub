"""Hang up partway through an upload, then let the retry succeed."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, close_during_request

PAYLOAD = b"x" * (1024 * 1024)


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        # Read 64 KiB of the first upload's body, then close.  Later
        # requests are read and answered as usual.
        server.use_headers(
            close_during_request(after_body_bytes=64 * 1024, times=1)
        )

        try:
            await client.put(f"{server.url}object", content=PAYLOAD)
        except httpx.TransportError:
            pass
        else:
            raise AssertionError("expected the first upload to fail")

        response = await client.put(f"{server.url}object", content=PAYLOAD)
        assert response.status_code == 200

        first, second = server.requests
        # The cut upload is recorded with the bytes the server read.
        assert first.body_complete is False
        assert first.body == PAYLOAD[: 64 * 1024]
        assert second.body_complete is True
        assert second.body == PAYLOAD

        first_exchange = server.exchanges[0]
        assert first_exchange.response is None
        assert first_exchange.closed is not None
        assert first_exchange.closed.reason == "request_read"
        assert first_exchange.closed.phase == "request_body"


if __name__ == "__main__":
    asyncio.run(main())
