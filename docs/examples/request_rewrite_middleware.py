"""Rewrite each request before routes and handlers see it."""

import asyncio

import httpx

from localstub import (
    AsyncHTTPTestServer,
    HTTPResponse,
    ResponderContext,
    ResponderNext,
    ResponseSpec,
)


async def strip_version_prefix(
    ctx: ResponderContext, call_next: ResponderNext
) -> ResponseSpec:
    target = ctx.request.target
    if not target.startswith("/v2/"):
        return await call_next()
    # clone_request() returns a new context; pass it to call_next() so
    # the rest of the chain sees the rewritten request.
    rewritten = ctx.clone_request(
        target=target.removeprefix("/v2"),
        headers={"X-Api-Version": "2"},
    )
    return await call_next(ctx=rewritten)


def get_item(ctx: ResponderContext) -> HTTPResponse:
    version = ctx.request.headers.get("X-Api-Version", "1")
    return HTTPResponse.json({"path": ctx.request.target, "v": version})


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.use(strip_version_prefix)
        server.add_route("GET", "/items/1", get_item)

        response = await client.get(f"{server.url}v2/items/1")
        assert response.json() == {"path": "/items/1", "v": "2"}

        response = await client.get(f"{server.url}items/1")
        assert response.json() == {"path": "/items/1", "v": "1"}

        # The recording keeps the request as the client sent it.
        first = server.requests[0]
        assert first.target == "/v2/items/1"
        assert "X-Api-Version" not in first.headers


if __name__ == "__main__":
    asyncio.run(main())
