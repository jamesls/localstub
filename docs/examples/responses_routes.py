"""Return a different response for each method and path."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, HTTPResponse, ResponderContext


def get_widget(ctx: ResponderContext) -> HTTPResponse:
    return HTTPResponse.json({"id": 1, "name": "example"})


def create_widget(ctx: ResponderContext) -> HTTPResponse:
    name = ctx.request.json_body["name"]
    return HTTPResponse.json({"id": 2, "name": name}, status=201)


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.add_route("GET", "/widgets/1", get_widget)
        server.add_route("POST", "/widgets", create_widget)
        # Requests that match no route get the default response.
        server.set_json_response({"error": "not found"}, status=404)

        response = await client.get(f"{server.url}widgets/1")
        assert response.json() == {"id": 1, "name": "example"}

        response = await client.post(
            f"{server.url}widgets", json={"name": "new"}
        )
        assert response.status_code == 201
        assert response.json() == {"id": 2, "name": "new"}

        # The method must match too.
        response = await client.delete(f"{server.url}widgets/1")
        assert response.status_code == 404

        # The query string is part of the path a route matches.
        response = await client.get(f"{server.url}widgets/1?verbose=1")
        assert response.status_code == 404


if __name__ == "__main__":
    asyncio.run(main())
