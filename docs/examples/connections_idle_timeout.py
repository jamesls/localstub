"""Close idle keep-alive connections and check that the client reconnects."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        # Close a connection when no new request starts within 50 ms of
        # the previous response.
        server.set_keep_alive(timeout=0.05)

        first = await client.get(server.url)

        # Wait for the server to close the idle connection instead of
        # sleeping for a fixed time.
        closed = await server.next_closed_connection(timeout=1.0)
        assert closed.reason == "idle_timeout"
        assert closed.phase == "idle"
        assert closed.requests_completed == 1

        # The client must notice the closed connection and open a new one.
        second = await client.get(server.url)

        assert first.status_code == 200
        assert second.status_code == 200
        first_request, second_request = server.requests
        assert first_request.client != second_request.client


if __name__ == "__main__":
    asyncio.run(main())
