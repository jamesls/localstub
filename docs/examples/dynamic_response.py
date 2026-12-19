"""Build each response from the request the client sent."""

import asyncio
from urllib.parse import parse_qs, urlsplit

import httpx

from localstub import AsyncHTTPTestServer, HTTPResponse, ResponderContext


def list_widgets(ctx: ResponderContext) -> HTTPResponse:
    query = parse_qs(urlsplit(ctx.request.target).query)
    page = int(query.get("page", ["1"])[0])
    return HTTPResponse.json({"page": page, "widgets": [f"w{page}"]})


def require_auth(ctx: ResponderContext) -> HTTPResponse:
    if "Authorization" not in ctx.request.headers:
        return HTTPResponse.json({"error": "unauthorized"}, status=401)
    return HTTPResponse.json({"ok": True})


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.handler = list_widgets

        response = await client.get(f"{server.url}widgets", params={"page": 2})
        assert response.json() == {"page": 2, "widgets": ["w2"]}

        # Replace the handler; the next request uses the new one.
        server.handler = require_auth

        response = await client.get(f"{server.url}widgets")
        assert response.status_code == 401

        response = await client.get(
            f"{server.url}widgets",
            headers={"Authorization": "Bearer token"},
        )
        assert response.status_code == 200


if __name__ == "__main__":
    asyncio.run(main())
