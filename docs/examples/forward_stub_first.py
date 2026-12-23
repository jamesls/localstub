"""Answer the first proxied request with a 503, then forward the rest."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, HTTPResponse


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as upstream,
        AsyncHTTPTestServer(forward_proxy=True) as proxy,
    ):
        upstream.set_text_response("real data")
        # A response sequence runs before forwarding, so its items are
        # served locally. Once it runs out, requests go upstream.
        proxy.set_response_sequence([
            HTTPResponse.text("try again", status=503),
        ])

        async with httpx.AsyncClient(proxy=proxy.url) as client:
            first = await client.get(f"{upstream.url}data")
            second = await client.get(f"{upstream.url}data")

        assert first.status_code == 503
        assert second.text == "real data"
        assert len(proxy.requests) == 2
        # Only the forwarded request reached the upstream.
        assert len(upstream.requests) == 1


if __name__ == "__main__":
    asyncio.run(main())
