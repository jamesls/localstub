"""Forward plain-HTTP proxy requests to the real server and record them."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as upstream,
        AsyncHTTPTestServer(forward_proxy=True) as proxy,
    ):
        upstream.set_json_response({"items": []})

        async with httpx.AsyncClient(proxy=proxy.url) as client:
            response = await client.get(f"{upstream.url}items")

        assert response.json() == {"items": []}

        # The proxy records the absolute-form target the client sent.
        assert proxy.last_request is not None
        assert proxy.last_request.target == f"{upstream.url}items"
        assert proxy.last_request.effective_path == "/items"
        assert proxy.last_response is not None
        assert proxy.last_response.status == 200

        # The upstream receives an origin-form request.
        assert upstream.last_request is not None
        assert upstream.last_request.target == "/items"


if __name__ == "__main__":
    asyncio.run(main())
