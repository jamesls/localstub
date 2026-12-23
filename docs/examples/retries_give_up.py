"""Fail every request and check that the client stops after N attempts."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, HTTPResponse


async def get_with_retries(
    client: httpx.AsyncClient, url: str, max_attempts: int = 3
) -> httpx.Response:
    """Stand-in for the client code under test."""
    response = await client.get(url)
    for _ in range(max_attempts - 1):
        if response.status_code < 500:
            break
        response = await client.get(url)
    return response


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        # The default response answers every request, so the server
        # never runs out of failures.
        server.set_default_response(HTTPResponse(status=503))

        response = await get_with_retries(client, server.url, max_attempts=4)

        assert response.status_code == 503
        assert len(server.requests) == 4


if __name__ == "__main__":
    asyncio.run(main())
