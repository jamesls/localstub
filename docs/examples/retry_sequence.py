"""Return two 503 errors, then a success, and count the client's retries."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, HTTPResponse


async def get_with_retries(
    client: httpx.AsyncClient, url: str, max_attempts: int = 4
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
        # Each request takes the next item in the list.
        server.set_response_sequence([
            HTTPResponse(status=503),
            HTTPResponse(status=503),
            HTTPResponse.json({"status": "ready"}),
        ])

        response = await get_with_retries(client, server.url)

        assert response.status_code == 200
        assert response.json() == {"status": "ready"}
        # One first attempt plus two retries.  The client allows four
        # attempts, so a fourth request would mean it didn't stop at
        # the 200.
        assert len(server.requests) == 3


if __name__ == "__main__":
    asyncio.run(main())
