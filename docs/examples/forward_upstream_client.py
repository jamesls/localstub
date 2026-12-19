"""Forward proxy requests through an AsyncioClient you configure."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, AsyncioClient


async def main() -> None:
    async with AsyncHTTPTestServer() as upstream:
        upstream.set_text_response("ok")

        # You created upstream_client, so you close it: the server
        # never closes an injected client.
        upstream_client = AsyncioClient(connect_timeout=5.0, read_timeout=10.0)
        async with (
            upstream_client,
            AsyncHTTPTestServer(upstream_client=upstream_client) as proxy,
            httpx.AsyncClient(proxy=proxy.url) as client,
        ):
            response = await client.get(upstream.url)

        assert response.text == "ok"
        assert len(upstream.requests) == 1


if __name__ == "__main__":
    asyncio.run(main())
