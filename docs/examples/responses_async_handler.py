"""Hold a response in an async handler until the test releases it."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, HTTPResponse, ResponderContext


async def main() -> None:
    arrived = asyncio.Event()
    release = asyncio.Event()

    async def wait_for_release(ctx: ResponderContext) -> HTTPResponse:
        arrived.set()
        await release.wait()
        return HTTPResponse.text("released")

    async with (
        AsyncHTTPTestServer(handler=wait_for_release) as server,
        httpx.AsyncClient() as client,
        asyncio.timeout(5),
    ):
        pending = asyncio.create_task(client.get(server.url))

        # The request has arrived, but its response is on hold.
        await arrived.wait()
        assert not pending.done()

        release.set()
        response = await pending

        assert response.text == "released"


if __name__ == "__main__":
    asyncio.run(main())
