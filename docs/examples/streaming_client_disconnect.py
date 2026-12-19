"""Check what the server records when a client leaves mid-stream."""

import asyncio
from collections.abc import AsyncIterator

import httpx

from localstub import AsyncHTTPTestServer, HTTPResponse, ResponderContext


async def main() -> None:
    producer_closed = asyncio.Event()

    async def events() -> AsyncIterator[bytes | asyncio.Event]:
        try:
            yield b"event 1\n"
            # Wait for an event nobody sets, like a quiet live feed.
            yield asyncio.Event()
            yield b"event 2\n"
        finally:
            producer_closed.set()

    def live_feed(ctx: ResponderContext) -> HTTPResponse:
        return HTTPResponse.stream(events())

    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.handler = live_feed

        async with client.stream("GET", f"{server.url}feed") as response:
            lines = response.aiter_lines()
            assert await anext(lines) == "event 1"
        # Leaving the block before the body ends closes the connection.

        closed = await server.next_closed_connection(timeout=5)
        assert closed.reason == "client"
        assert closed.phase == "response_body"

        exchange = await server.next_exchange(timeout=5)
        assert exchange.closed is closed
        assert exchange.response is not None
        assert exchange.response.body == b"event 1\n"

        # The server closed the generator with aclose(), so its
        # finally block ran.
        assert producer_closed.is_set()


if __name__ == "__main__":
    asyncio.run(main())
