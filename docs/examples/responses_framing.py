"""Send responses whose framing a client has to cope with."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, Headers, HTTPResponse


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        # Declare 10 bytes, send 5, then close the connection.
        server.set_raw_response(
            b"hello",
            headers={"Content-Length": "10", "Connection": "close"},
        )

        try:
            await client.get(server.url)
        except httpx.RemoteProtocolError:
            pass
        else:
            raise AssertionError("expected an incomplete body error")

        # The constructor adds no Content-Length, unlike the factories.
        # The server sends body bytes as given, so you write the chunk
        # framing yourself, here with a trailer after the last chunk.
        server.set_default_response(
            HTTPResponse(
                headers=Headers.from_items([("Transfer-Encoding", "chunked")]),
                body=b"5\r\nhello\r\n0\r\nX-Checksum: abc\r\n\r\n",
            )
        )

        response = await client.get(server.url)

        assert response.content == b"hello"
        assert "content-length" not in response.headers


if __name__ == "__main__":
    asyncio.run(main())
