"""Drop the connection partway through a response body."""

import asyncio

import httpx

from localstub import (
    AsyncHTTPTestServer,
    DropConnection,
    FaultyTransmission,
)

BODY = bytes(range(256)) * 16


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.set_raw_response(BODY)
        # Send the status line, the headers (including Content-Length:
        # 4096), and the first 1000 body bytes, then close.
        server.set_transmission_strategy(
            FaultyTransmission([DropConnection(after_bytes=1000)])
        )

        received = b""
        try:
            async with client.stream("GET", f"{server.url}file") as response:
                assert response.status_code == 200
                async for data in response.aiter_bytes():
                    received += data
        except httpx.RemoteProtocolError:
            pass
        else:
            raise AssertionError("expected the download to be cut short")

        assert received == BODY[:1000]

        closed = await server.next_closed_connection(timeout=5)
        assert closed.reason == "response_aborted"
        assert closed.phase == "response_body"

        # The recorded response holds the full configured body; its
        # wire bytes hold what was actually sent.
        recorded = server.last_response
        assert recorded is not None
        assert recorded.body == BODY
        assert recorded.wire_raw_bytes.endswith(b"\r\n\r\n" + BODY[:1000])


if __name__ == "__main__":
    asyncio.run(main())
