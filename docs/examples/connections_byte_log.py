"""Read every byte exchanged on one connection."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.set_text_response("hello")
        await client.get(server.url + "one")
        await client.get(server.url + "two")

        client_address = server.requests[0].client
        assert client_address is not None

        # The byte log holds both requests and both responses, in order,
        # because they shared a connection.
        received = server.get_connection_bytes_received(client_address)
        sent = server.get_connection_bytes_sent(client_address)
        assert received is not None
        assert sent is not None
        assert received.startswith(b"GET /one HTTP/1.1\r\n")
        assert b"GET /two HTTP/1.1\r\n" in received
        assert sent.count(b"HTTP/1.1 200 OK\r\n") == 2

        # Nothing was evicted, because the log is under its size limit.
        assert (
            server.get_connection_dropped_bytes_received(client_address) == 0
        )
        assert server.get_connection_dropped_bytes_sent(client_address) == 0


if __name__ == "__main__":
    asyncio.run(main())
