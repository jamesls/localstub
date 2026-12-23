"""Send each response body through a custom transmission strategy."""

import asyncio
from typing import override

import httpx

from localstub import AbortTransmission, AsyncHTTPTestServer, HTTPResponse
from localstub.server import TransmissionStrategy, Writer


class StallAfterFirstByte(TransmissionStrategy):
    """Send the first byte of the body, then the rest after a delay."""

    def __init__(self, delay: float) -> None:
        self.delay = delay

    @override
    async def write_body(
        self, writer: Writer, body: bytes
    ) -> AbortTransmission | None:
        writer.write(body[:1])
        await writer.drain()
        await asyncio.sleep(self.delay)
        writer.write(body[1:])
        await writer.drain()
        # Return AbortTransmission() instead to close the connection.
        return None


async def main() -> None:
    async with (
        AsyncHTTPTestServer(
            default_response=HTTPResponse.text("hello")
        ) as server,
        httpx.AsyncClient() as client,
    ):
        server.set_transmission_strategy(StallAfterFirstByte(delay=0.5))

        # The stall is longer than the read timeout.
        async with client.stream("GET", server.url, timeout=0.2) as response:
            # The headers and first byte arrive; the rest is late.
            assert response.status_code == 200
            chunks = response.aiter_raw()
            assert await anext(chunks) == b"h"
            try:
                await anext(chunks)
            except httpx.ReadTimeout:
                pass
            else:
                raise AssertionError("expected a read timeout")

        response = await client.get(server.url, timeout=2)
        assert response.text == "hello"


if __name__ == "__main__":
    asyncio.run(main())
