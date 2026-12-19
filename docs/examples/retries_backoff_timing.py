"""Check the delay a client waits between retries."""

import asyncio
from itertools import pairwise

import httpx

from localstub import AsyncHTTPTestServer, HTTPResponse


async def get_with_backoff(
    client: httpx.AsyncClient, url: str, base_delay: float
) -> httpx.Response:
    """Stand-in for client code with exponential backoff."""
    delay = base_delay
    response = await client.get(url)
    for _ in range(2):
        if response.status_code < 500:
            break
        await asyncio.sleep(delay)
        delay *= 2
        response = await client.get(url)
    return response


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.set_response_sequence([
            HTTPResponse(status=503),
            HTTPResponse(status=503),
            HTTPResponse.json({"status": "ready"}),
        ])

        response = await get_with_backoff(client, server.url, 0.1)
        assert response.status_code == 200

        # Monotonic times at which the server received each attempt.
        times = [server.get_request_timestamp(r) for r in server.requests]
        gaps = [later - earlier for earlier, later in pairwise(times)]

        # Assert lower bounds only.  A busy CI machine can stretch a
        # gap.  The 20 ms margin covers asyncio ending a sleep up to
        # one clock tick early (about 16 ms on Windows).
        assert gaps[0] >= 0.1 - 0.02
        assert gaps[1] >= 0.2 - 0.02


if __name__ == "__main__":
    asyncio.run(main())
