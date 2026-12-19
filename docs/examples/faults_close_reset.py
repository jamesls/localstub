"""Reset the connection instead of responding, to test reset handling."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, CloseConnection


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        # reset=True sends a TCP RST in place of the usual FIN.
        server.set_default_response(CloseConnection(reset=True))

        # httpx reports a reset as ReadError.  The same close without
        # reset=True raises RemoteProtocolError instead.
        try:
            await client.get(server.url)
        except httpx.ReadError:
            pass
        else:
            raise AssertionError("expected a connection reset")

        closed = await server.next_closed_connection(timeout=5)
        assert closed.reason == "close_response"
        assert closed.phase == "response"
        assert closed.reset is True


if __name__ == "__main__":
    asyncio.run(main())
