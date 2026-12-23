"""Wait for a request that a client sends in the background."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer


async def send_heartbeat(client: httpx.AsyncClient) -> None:
    # Stands in for client code that sends a request on its own schedule.
    await client.post("heartbeat", json={"status": "alive"})


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient(base_url=server.url) as client,
    ):
        task = asyncio.create_task(send_heartbeat(client))

        # Wait for the request instead of sleeping.  If no request
        # arrives within 5 seconds, next_request() raises TimeoutError.
        request = await server.next_request(timeout=5)

        assert request.target == "/heartbeat"
        assert request.json_body == {"status": "alive"}
        await task

        # With no further request, the wait times out.
        try:
            await server.next_request(timeout=0.1)
        except TimeoutError:
            pass
        else:
            raise AssertionError("expected no second request")


if __name__ == "__main__":
    asyncio.run(main())
