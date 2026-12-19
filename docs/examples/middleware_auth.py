"""Answer requests without credentials before routes and handlers run."""

import asyncio

import httpx

from localstub import (
    AsyncHTTPTestServer,
    HTTPResponse,
    ResponderContext,
    ResponderNext,
    ResponseSpec,
)


async def require_token(
    ctx: ResponderContext, call_next: ResponderNext
) -> ResponseSpec:
    if ctx.request.headers.get("Authorization") != "Bearer secret":
        # Returning a response without calling call_next() answers the
        # request here; routes and the handler never see it.
        return HTTPResponse.json({"error": "unauthorized"}, status=401)
    # call_next() runs the rest of the chain and returns its response.
    return await call_next()


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.add_route(
            "GET", "/items", lambda ctx: HTTPResponse.json(["a", "b"])
        )
        server.use(require_token)

        response = await client.get(f"{server.url}items")
        assert response.status_code == 401

        response = await client.get(
            f"{server.url}items",
            headers={"Authorization": "Bearer secret"},
        )
        assert response.json() == ["a", "b"]


if __name__ == "__main__":
    asyncio.run(main())
