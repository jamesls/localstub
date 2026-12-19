"""Pair each request with the response the server sent for it."""

import asyncio
from datetime import UTC

import httpx

from localstub import AsyncHTTPTestServer, HTTPResponse, ResponderContext


def handler(ctx: ResponderContext) -> HTTPResponse:
    if ctx.request.target == "/missing":
        return HTTPResponse.json({"error": "not found"}, status=404)
    return HTTPResponse.json({"ok": True})


async def main() -> None:
    async with (
        AsyncHTTPTestServer(handler=handler) as server,
        httpx.AsyncClient() as client,
    ):
        await client.get(f"{server.url}found")
        await asyncio.sleep(0.1)
        await client.get(f"{server.url}missing")

        # Responses are recorded like requests, oldest first.
        assert [r.status for r in server.responses] == [200, 404]
        missing = server.responses[1]
        assert missing.reason == "Not Found"
        assert missing.headers["content-type"] == "application/json"
        assert missing.wire_raw_bytes.startswith(b"HTTP/1.1 404 Not Found\r\n")

        # An exchange joins one request to its response.
        exchange = server.exchanges[1]
        assert exchange.request is server.requests[1]
        assert exchange.response is missing
        assert exchange.request_timestamp.tzinfo is UTC
        assert exchange.response_timestamp is not None

        # Monotonic receive times, for measuring gaps between requests.
        # The margin covers asyncio ending a sleep up to one clock tick
        # early (about 16 ms on Windows).
        first, second = server.requests
        gap = server.get_request_timestamp(
            second
        ) - server.get_request_timestamp(first)
        assert gap >= 0.1 - 0.02


if __name__ == "__main__":
    asyncio.run(main())
