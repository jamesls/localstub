"""Corrupt a forwarded HTTPS response to test client error handling."""

import asyncio
import ssl

import httpx

from localstub import (
    AsyncHTTPTestServer,
    AsyncTLSInterceptProxy,
    ByteFlip,
    fault_step_transformer,
)


async def main() -> None:
    async with AsyncHTTPTestServer() as upstream:
        upstream.set_text_response("ready")

        async with AsyncTLSInterceptProxy(
            default_mode="forward",
            upstream_tls=False,
            # XOR the first body byte with 0x20: "r" becomes "R".
            response_transformer=fault_step_transformer(
                ByteFlip(offset=0, mask=0x20)
            ),
        ) as proxy:
            verify = ssl.create_default_context(
                cafile=str(proxy.ca.ca_pem_path())
            )
            async with httpx.AsyncClient(
                proxy=proxy.endpoint_url, verify=verify
            ) as client:
                response = await client.get(
                    f"https://{upstream.host}:{upstream.port}/status"
                )

            recorded = await proxy.next_response(timeout=1.0)

        # The client saw the corrupted body...
        assert response.text == "Ready"
        # ...and the recording holds what the upstream sent.
        assert recorded.body == b"ready"


if __name__ == "__main__":
    asyncio.run(main())
