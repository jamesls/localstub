"""Tell connections apart by the client address of each request."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer


async def main() -> None:
    async with AsyncHTTPTestServer() as server:
        async with httpx.AsyncClient() as pooled:
            await pooled.get(f"{server.url}a")
            await pooled.get(f"{server.url}b")
        async with httpx.AsyncClient() as fresh:
            await fresh.get(f"{server.url}c")

        a, b, c = server.requests
        assert a.client is not None
        host, port = a.client
        assert host == "127.0.0.1"
        assert port > 0

        # One pooled client reused its connection, so the address matches.
        assert a.client == b.client
        # A second client opened its own connection from another port.
        assert c.client != a.client


if __name__ == "__main__":
    asyncio.run(main())
