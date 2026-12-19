"""Stub a JSON response and assert on the request the client sent."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer


async def main() -> None:
    async with AsyncHTTPTestServer() as server:
        # Every request to the server now gets this JSON body.
        server.set_json_response({"status": "ok"})

        # Point a real HTTP client at the server's URL.
        async with httpx.AsyncClient() as client:
            response = await client.get(f"{server.url}status")

        assert response.status_code == 200
        assert response.json() == {"status": "ok"}

        # The server recorded the request the client sent.
        request = server.last_request
        assert request is not None
        assert request.method == "GET"
        assert request.target == "/status"
        assert request.headers["user-agent"].startswith("python-httpx/")

        # wire_raw_bytes holds the exact bytes the client sent.
        request_line = request.wire_raw_bytes.split(b"\r\n")[0]
        assert request_line == b"GET /status HTTP/1.1"

        print(f"response: {response.status_code} {response.json()}")
        print(f"request line: {request_line.decode()}")


if __name__ == "__main__":
    asyncio.run(main())
