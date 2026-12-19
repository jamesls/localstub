"""Close a reused connection after it receives a request."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, CloseConnection, HTTPResponse


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        # The first request succeeds and leaves the connection in the
        # client's pool.  The second request reuses it, and the server
        # reads that request and closes without a response.
        server.set_response_sequence([
            HTTPResponse.json({"ok": True}),
            CloseConnection(),
        ])

        await client.get(server.url)
        try:
            await client.get(server.url)
            raise AssertionError("expected the reused connection to fail")
        except httpx.RemoteProtocolError as exc:
            # httpx reports the close and does not retry.
            assert "without sending a response" in str(exc)

        closed = await server.next_closed_connection(timeout=1.0)
        assert closed.reason == "close_response"
        assert closed.phase == "response"
        assert closed.requests_completed == 2

        # The sequence is used up, so the next request gets the default
        # response on a new connection.
        retry = await client.get(server.url)
        assert retry.status_code == 200

        clients = [request.client for request in server.requests]
        assert clients[0] == clients[1]
        assert clients[1] != clients[2]


if __name__ == "__main__":
    asyncio.run(main())
