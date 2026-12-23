"""Wait for requests a client sends in the background."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer


async def send_heartbeats(base_url: str) -> None:
    async with httpx.AsyncClient() as client:
        for sequence in range(3):
            await client.post(f"{base_url}heartbeat", json={"seq": sequence})


async def main() -> None:
    async with AsyncHTTPTestServer() as server:
        task = asyncio.create_task(send_heartbeats(server.url))

        # Each call returns the oldest request not yet returned, so no
        # request is missed even if it arrived before the call.
        sequences: list[int] = []
        for _ in range(3):
            request = await server.next_request(timeout=5)
            sequences.append(request.json_body["seq"])
        assert sequences == [0, 1, 2]

        await task

        # With nothing left to return, the timeout raises TimeoutError.
        try:
            await server.next_request(timeout=0.1)
        except TimeoutError:
            pass
        else:
            raise AssertionError("expected no more requests")


if __name__ == "__main__":
    asyncio.run(main())
