"""Set the status code and headers of a stub response."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, HTTPResponse


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.set_json_response(
            {"title": "Not Found"},
            status=404,
            headers={
                "Content-Type": "application/problem+json",
                "X-Request-Id": "req-123",
            },
        )

        response = await client.get(f"{server.url}widgets/999")

        assert response.status_code == 404
        # Your Content-Type replaces the default; it isn't sent twice.
        assert response.headers.get_list("content-type") == [
            "application/problem+json"
        ]
        assert response.headers["x-request-id"] == "req-123"

        # A list of pairs can repeat a header name.
        server.set_default_response(
            HTTPResponse.text(
                "signed in",
                headers=[
                    ("Set-Cookie", "session=abc"),
                    ("Set-Cookie", "theme=dark"),
                ],
            )
        )

        response = await client.get(server.url)

        assert response.text == "signed in"
        assert response.headers.get_list("set-cookie") == [
            "session=abc",
            "theme=dark",
        ]


if __name__ == "__main__":
    asyncio.run(main())
