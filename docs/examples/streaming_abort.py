"""End a streamed body early to test how a client handles a cut stream."""

import asyncio

import httpx

from localstub import AbortTransmission, AsyncHTTPTestServer, HTTPResponse


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        # Two chunks go out, then the server closes the connection
        # without sending the terminal chunk.
        server.set_default_response(
            HTTPResponse.stream([
                b"part 1\n",
                b"part 2\n",
                AbortTransmission(),
            ])
        )

        received = b""
        try:
            async with client.stream("GET", f"{server.url}feed") as response:
                async for data in response.aiter_bytes():
                    received += data
        except httpx.RemoteProtocolError:
            pass
        else:
            raise AssertionError("expected the stream to be cut short")

        assert received == b"part 1\npart 2\n"

        closed = await server.next_closed_connection(timeout=5)
        assert closed.reason == "response_aborted"
        assert closed.phase == "response_body"
        assert closed.reset is False

        exchange = await server.next_exchange(timeout=5)
        assert exchange.response is not None
        assert exchange.response.body == b"part 1\npart 2\n"


if __name__ == "__main__":
    asyncio.run(main())
