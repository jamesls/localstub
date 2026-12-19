"""Hold the connection open with no response, then close it."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, CloseConnection


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient(timeout=httpx.Timeout(5.0, read=0.1)) as client,
    ):
        # The server reads the request, waits half a second, and closes
        # without writing anything.  The client's 0.1 second read
        # timeout expires first.
        server.set_default_response(CloseConnection(delay=0.5))

        try:
            await client.get(server.url)
        except httpx.ReadTimeout:
            pass
        else:
            raise AssertionError("expected the request to time out")

        # The server doesn't read during the delay, so it records its
        # own close, not the client giving up.
        closed = await server.next_closed_connection(timeout=5)
        assert closed.reason == "close_response"
        assert server.exchanges[0].response is None


if __name__ == "__main__":
    asyncio.run(main())
