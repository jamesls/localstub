"""Forward HTTPS client traffic to the real server and record it."""

import asyncio
import ssl

import httpx

from localstub import AsyncHTTPTestServer, AsyncTLSInterceptProxy


async def main() -> None:
    # Stands in for the real service. A real upstream speaks TLS, so
    # in your own code leave upstream_tls at its default of True.
    async with AsyncHTTPTestServer() as upstream:
        upstream.set_text_response("upstream response")

        async with AsyncTLSInterceptProxy(
            default_mode="forward",
            upstream_tls=False,
        ) as proxy:
            verify = ssl.create_default_context(
                cafile=str(proxy.ca.ca_pem_path())
            )
            async with httpx.AsyncClient(
                proxy=proxy.endpoint_url, verify=verify
            ) as client:
                response = await client.get(
                    f"https://{upstream.host}:{upstream.port}/health"
                )

            exchange = await proxy.next_exchange(timeout=1.0)

        # The client got the real response.
        assert response.text == "upstream response"
        # The proxy recorded the decrypted request and the response.
        assert exchange.request.method == "GET"
        assert exchange.request.target == "/health"
        assert exchange.response is not None
        assert exchange.response.status == 200
        assert exchange.response.body == b"upstream response"
        # The real server received the client's bytes unchanged.
        assert upstream.last_request is not None
        assert (
            upstream.last_request.wire_raw_bytes
            == exchange.request.wire_raw_bytes
        )


if __name__ == "__main__":
    asyncio.run(main())
