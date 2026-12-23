"""Assert on the method, target, headers, and body a client sent."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.set_json_response({"id": "item-1"}, status=201)

        response = await client.post(
            f"{server.url}v1/items?dry_run=true",
            content=b'{"name": "widget", "count": 3}',
            headers={
                "Content-Type": "application/json",
                "X-Request-Id": "abc123",
            },
        )
        assert response.status_code == 201

        request = server.last_request
        assert request is not None
        assert request.method == "POST"
        # The target is the request line's path and query, unparsed.
        assert request.target == "/v1/items?dry_run=true"

        # Header lookups ignore case.
        assert request.headers["x-request-id"] == "abc123"
        assert request.headers["Content-Type"] == "application/json"
        assert "authorization" not in request.headers

        # The body as bytes, as text, and parsed as JSON.
        assert request.body == b'{"name": "widget", "count": 3}'
        assert request.text == '{"name": "widget", "count": 3}'
        assert request.json_body == {"name": "widget", "count": 3}

        # Every request is kept in order, oldest first.
        await client.get(f"{server.url}v1/items/item-1")
        assert [r.target for r in server.requests] == [
            "/v1/items?dry_run=true",
            "/v1/items/item-1",
        ]
        assert server.last_request is server.requests[-1]


if __name__ == "__main__":
    asyncio.run(main())
