"""Return the same JSON response to every request."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.set_json_response({"id": 123, "name": "example"})

        response = await client.post(
            f"{server.url}widgets",
            json={"color": "blue"},
        )

        assert response.status_code == 200
        assert response.headers["content-type"] == "application/json"
        assert response.json() == {"id": 123, "name": "example"}

        # Every request gets the same response, whatever its path.
        response = await client.get(f"{server.url}anything/else")
        assert response.json() == {"id": 123, "name": "example"}


if __name__ == "__main__":
    asyncio.run(main())
