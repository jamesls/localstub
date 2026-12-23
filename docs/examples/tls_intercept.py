"""Intercept an HTTPS request and return a local stub response."""

import asyncio
import ssl

import httpx

from localstub import AsyncHTTPTestServer, AsyncTLSInterceptProxy


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        AsyncTLSInterceptProxy(server=server) as proxy,
    ):
        server.set_json_response({"source": "local stub"})

        # Trust the proxy's CA, which signs a certificate for each host.
        verify = ssl.create_default_context(cafile=str(proxy.ca.ca_pem_path()))
        async with httpx.AsyncClient(
            proxy=proxy.endpoint_url, verify=verify
        ) as client:
            response = await client.get("https://api.example.test/widgets")

        assert response.json() == {"source": "local stub"}

        # The server records the decrypted request, sent in origin form.
        request = server.last_request
        assert request is not None
        assert request.target == "/widgets"
        assert request.headers["host"] == "api.example.test"
        assert request.wire_raw_bytes.startswith(b"GET /widgets HTTP/1.1\r\n")


if __name__ == "__main__":
    asyncio.run(main())
