"""Retry through a 503 and a dropped connection, then succeed."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, CloseConnection, HTTPResponse


async def get_with_retries(
    client: httpx.AsyncClient, url: str, max_attempts: int = 3
) -> httpx.Response:
    """Stand-in for client code that retries 5xx and transport errors."""
    for _ in range(max_attempts - 1):
        try:
            response = await client.get(url)
        except httpx.TransportError:
            continue
        if response.status_code < 500:
            return response
    return await client.get(url)


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.set_response_sequence([
            HTTPResponse(status=503),
            CloseConnection(),
            HTTPResponse.json({"status": "ready"}),
        ])

        response = await get_with_retries(client, server.url)

        assert response.json() == {"status": "ready"}
        assert len(server.requests) == 3

        # The 503 kept the connection open, so the second attempt reused
        # it.  The close forced the third attempt onto a new connection.
        first, second, third = server.requests
        assert first.client == second.client
        assert third.client != second.client

        # The exchange for the dropped attempt has no response.
        assert server.exchanges[1].response is None
        closed = server.exchanges[1].closed
        assert closed is not None
        assert closed.reason == "close_response"


if __name__ == "__main__":
    asyncio.run(main())
