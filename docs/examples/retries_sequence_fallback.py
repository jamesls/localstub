"""Show what the server returns after a response sequence runs out."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, HTTPResponse, ResponderContext


def handler(ctx: ResponderContext) -> HTTPResponse:
    return HTTPResponse.json({"path": ctx.request.target})


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.handler = handler
        server.set_response_sequence([HTTPResponse(status=500)])

        # The sequence answers first, whatever the path.
        first = await client.get(f"{server.url}items")
        assert first.status_code == 500

        # Once the sequence is used up, the handler answers.
        second = await client.get(f"{server.url}items")
        assert second.status_code == 200
        assert second.json() == {"path": "/items"}

        # clear_requests() rewinds the sequence to its first item.
        server.clear_requests()
        third = await client.get(f"{server.url}items")
        assert third.status_code == 500


if __name__ == "__main__":
    asyncio.run(main())
