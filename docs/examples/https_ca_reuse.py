"""Save the proxy's CA in a directory and load it again on later runs."""

import asyncio
import ssl
import tempfile
from pathlib import Path

import httpx

from localstub import AsyncHTTPTestServer, AsyncTLSInterceptProxy, TLSProxyCA


async def fetch_through_proxy(ca: TLSProxyCA, trusted_pem: bytes) -> int:
    async with (
        AsyncHTTPTestServer() as server,
        AsyncTLSInterceptProxy(server=server, ca=ca) as proxy,
    ):
        verify = ssl.create_default_context(cadata=trusted_pem.decode())
        async with httpx.AsyncClient(
            proxy=proxy.endpoint_url, verify=verify
        ) as client:
            response = await client.get("https://api.example.test/")
        return response.status_code


async def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        ca_dir = Path(tmp) / "localstub-ca"

        # First run: the directory doesn't exist yet, so this creates
        # it, generates a new CA, and writes ca.pem, ca.key, and ca.p12.
        first = TLSProxyCA.from_directory(ca_dir)
        assert sorted(p.name for p in ca_dir.iterdir()) == [
            "ca.key",
            "ca.p12",
            "ca.pem",
        ]
        pem_path = first.ca_pem_path()
        original_pem = pem_path.read_bytes()

        # Later runs load the same CA, so a client that trusts ca.pem
        # keeps working without trusting a new certificate each time.
        second = TLSProxyCA.from_directory(ca_dir)
        assert second.ca_pem_path() == pem_path
        assert pem_path.read_bytes() == original_pem
        # A client that trusts only the first run's PEM still connects.
        assert await fetch_through_proxy(second, original_pem) == 200


if __name__ == "__main__":
    asyncio.run(main())
