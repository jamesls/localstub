"""Test a synchronous HTTP client by running it in a worker thread."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer


def fetch_widget(base_url: str, widget_id: int) -> dict[str, object]:
    # Stands in for the synchronous client under test (requests, boto3).
    with httpx.Client(base_url=base_url) as client:
        response = client.get(f"widgets/{widget_id}")
        response.raise_for_status()
        return response.json()


async def main() -> None:
    async with AsyncHTTPTestServer() as server:
        server.set_json_response({"id": 7, "name": "gear"})

        # Calling fetch_widget() directly would block the event loop
        # that runs the server, and the request would never be answered.
        widget = await asyncio.to_thread(fetch_widget, server.url, 7)

        assert widget == {"id": 7, "name": "gear"}
        assert server.last_request is not None
        assert server.last_request.target == "/widgets/7"


if __name__ == "__main__":
    asyncio.run(main())
