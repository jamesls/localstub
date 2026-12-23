"""Cut only the first download short, so a retry can succeed."""

import asyncio

import httpx

from localstub import (
    AsyncHTTPTestServer,
    DropConnection,
    FaultyTransmission,
    HTTPResponse,
    ImmediateTransmission,
    ResponderContext,
)

BODY = b"x" * 4096


async def get_with_retry(client: httpx.AsyncClient, url: str) -> bytes:
    """Stand-in for client code that retries one failed download."""
    try:
        response = await client.get(url)
    except httpx.RemoteProtocolError:
        response = await client.get(url)
    return response.content


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        drop = FaultyTransmission([DropConnection(after_bytes=1000)])

        def handler(ctx: ResponderContext) -> HTTPResponse:
            # The server reads the strategy after the handler returns,
            # so the handler can choose it for its own response.
            if len(server.requests) == 1:
                server.set_transmission_strategy(drop)
            else:
                server.set_transmission_strategy(ImmediateTransmission())
            return HTTPResponse.raw(BODY)

        server.handler = handler

        content = await get_with_retry(client, f"{server.url}file")

        assert content == BODY
        assert len(server.requests) == 2
        first, second = server.exchanges
        assert first.closed is not None
        assert first.closed.reason == "response_aborted"
        assert second.closed is None


if __name__ == "__main__":
    asyncio.run(main())
