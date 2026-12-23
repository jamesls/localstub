"""Hold a response back to test a client's read timeout before headers."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, HTTPResponse, ResponderContext


async def main() -> None:
    release = asyncio.Event()

    async def slow_handler(ctx: ResponderContext) -> HTTPResponse:
        # The server has read the whole request.  It sends nothing until
        # the test sets the event, so the client sees no status line.
        await release.wait()
        return HTTPResponse.json({"path": ctx.request.target})

    async with (
        AsyncHTTPTestServer(handler=slow_handler) as server,
        httpx.AsyncClient(timeout=httpx.Timeout(5.0, read=0.2)) as client,
    ):
        try:
            await client.get(f"{server.url}report")
        except httpx.ReadTimeout:
            pass
        else:
            raise AssertionError("expected the request to time out")

        # The request was recorded before the handler ran.
        assert server.last_request is not None
        assert server.last_request.target == "/report"

        # Let the handler finish.  The client has already gone, so the
        # server records the close as the client's.
        release.set()
        closed = await server.next_closed_connection(timeout=5)
        assert closed.reason == "client"


if __name__ == "__main__":
    asyncio.run(main())
