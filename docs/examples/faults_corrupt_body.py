"""Flip a byte in a response body to test checksum validation."""

import asyncio
import hashlib

import httpx

from localstub import (
    AsyncHTTPTestServer,
    ByteFlip,
    FaultyTransmission,
)

BODY = b"object contents\n" * 64


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        # The checksum header describes the body as configured.
        server.set_raw_response(
            BODY,
            headers={"x-checksum-sha256": hashlib.sha256(BODY).hexdigest()},
        )
        # XOR the byte at offset 10 with 0xFF on its way to the client.
        server.set_transmission_strategy(
            FaultyTransmission([ByteFlip(offset=10)])
        )

        response = await client.get(f"{server.url}object")

        # The response arrives complete, so only a checksum check
        # catches the corruption.
        assert response.status_code == 200
        assert len(response.content) == len(BODY)
        actual = hashlib.sha256(response.content).hexdigest()
        assert actual != response.headers["x-checksum-sha256"]
        assert response.content[10] == BODY[10] ^ 0xFF


if __name__ == "__main__":
    asyncio.run(main())
