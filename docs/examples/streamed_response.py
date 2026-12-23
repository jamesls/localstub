"""Stream a response body chunk by chunk from an async generator."""

import asyncio
from collections.abc import AsyncIterator

import httpx

from localstub import (
    AsyncHTTPTestServer,
    HTTPResponse,
    Pause,
    ResponderContext,
)


async def tokens() -> AsyncIterator[str | Pause]:
    for token in ["Hello", ", ", "world", "!"]:
        yield token
        yield Pause(0.05)


def stream_tokens(ctx: ResponderContext) -> HTTPResponse:
    # An async generator runs once, so build a new response per request.
    return HTTPResponse.stream(
        tokens(), headers={"Content-Type": "text/plain"}
    )


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.handler = stream_tokens

        received: list[str] = []
        async with client.stream("GET", f"{server.url}generate") as response:
            assert response.headers["Transfer-Encoding"] == "chunked"
            async for text in response.aiter_text():
                received.append(text)

        assert "".join(received) == "Hello, world!"

        exchange = await server.next_exchange(timeout=5)
        assert exchange.response is not None
        assert exchange.response.body == b"Hello, world!"


if __name__ == "__main__":
    asyncio.run(main())
