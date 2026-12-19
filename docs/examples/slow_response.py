"""Trickle a response body to test a client's read timeout."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, ThrottledTransmission


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient(timeout=httpx.Timeout(5.0, read=0.1)) as client,
    ):
        server.set_raw_response(b"x" * 4096)

        # Send the body 1 KiB at a time with a pause between chunks.  The
        # headers and the first chunk arrive right away; the client then
        # waits longer than its read timeout for the second chunk.
        server.set_transmission_strategy(
            ThrottledTransmission(chunk_size=1024, delay=0.5)
        )

        async with client.stream("GET", f"{server.url}download") as response:
            # The headers arrived in time; the stall is in the body.
            assert response.status_code == 200
            try:
                await response.aread()
            except httpx.ReadTimeout:
                pass
            else:
                raise AssertionError("expected the download to time out")

        assert server.last_request is not None
        assert server.last_request.target == "/download"

        # The server doesn't watch the socket while it sleeps.  It finds
        # out the client left when a later chunk write fails.
        closed = await server.next_closed_connection(timeout=5)
        assert closed.reason == "client"


if __name__ == "__main__":
    asyncio.run(main())
