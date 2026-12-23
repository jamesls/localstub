"""Check that a client reuses one connection for sequential requests."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer


async def main() -> None:
    async with AsyncHTTPTestServer() as server:
        async with httpx.AsyncClient() as client:
            await client.get(server.url)
            await client.get(server.url)

        # Leaving the client's block closes its pool, which closes the
        # connection.  The server records one event per connection.
        closed = await server.next_closed_connection(timeout=1.0)

        # Requests that arrive on the same connection share a client
        # (host, port) address.
        first, second = server.requests
        assert first.client == second.client

        assert closed.client == first.client
        assert closed.reason == "client"
        assert closed.phase == "idle"
        assert closed.requests_completed == 2


if __name__ == "__main__":
    asyncio.run(main())
