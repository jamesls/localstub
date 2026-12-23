"""Forward a chunked upload with its chunk framing intact."""

import asyncio
from collections.abc import AsyncIterator

import httpx

from localstub import AsyncHTTPTestServer, RawForwarder


async def chunks() -> AsyncIterator[bytes]:
    # httpx sends a body of unknown length with chunked encoding.
    yield b"hello "
    yield b"world"


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as upstream,
        AsyncHTTPTestServer(raw_forwarder=RawForwarder()) as proxy,
    ):
        async with httpx.AsyncClient(proxy=proxy.url) as client:
            response = await client.put(
                f"{upstream.url}upload", content=chunks()
            )

        assert response.status_code == 200
        received = upstream.last_request
        assert received is not None
        assert received.headers["Transfer-Encoding"] == "chunked"
        assert received.body == b"hello world"
        # The upstream got the chunks exactly as the client framed them.
        assert proxy.last_request is not None
        assert received.wire_body_bytes == proxy.last_request.wire_body_bytes
        assert received.wire_body_bytes.startswith(b"6\r\nhello \r\n")


if __name__ == "__main__":
    asyncio.run(main())
