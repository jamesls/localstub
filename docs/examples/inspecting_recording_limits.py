"""See which records the server keeps when it exceeds its history limit."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer


async def main() -> None:
    async with (
        AsyncHTTPTestServer(recording_buffer_size=2) as server,
        httpx.AsyncClient() as client,
    ):
        for path in ("a", "b", "c"):
            await client.get(f"{server.url}{path}")

        # The history keeps the newest two requests and exchanges.
        assert [r.target for r in server.requests] == ["/b", "/c"]
        assert len(server.exchanges) == 2

        # Nothing called next_request(), so its buffer also filled up
        # and dropped the oldest unread request.
        assert server.dropped_requests == 1
        first = await server.next_request(timeout=1)
        assert first.target == "/b"


if __name__ == "__main__":
    asyncio.run(main())
