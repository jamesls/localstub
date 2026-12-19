"""Replace real JSON responses with a 503 using a response transformer."""

import asyncio
import ssl

import httpx

from localstub import (
    AsyncHTTPTestServer,
    AsyncTLSInterceptProxy,
    HTTPResponse,
    TransformContext,
    TransformResult,
)


def fail_json_responses(context: TransformContext) -> TransformResult:
    # get_content_type() drops parameters and lowercases the type.
    content_type = context.headers.get_content_type()
    if content_type == "application/json" or content_type.endswith("+json"):
        return TransformResult(
            override_response=HTTPResponse.json(
                {"error": "SlowDown"},
                status=503,
                headers={"Retry-After": "1"},
            )
        )
    # An empty result relays the upstream response unchanged.
    return TransformResult()


async def main() -> None:
    async with AsyncHTTPTestServer() as upstream:
        upstream.add_route(
            "GET", "/items", lambda ctx: HTTPResponse.json({"items": []})
        )
        upstream.add_route(
            "GET", "/readme", lambda ctx: HTTPResponse.text("hello")
        )

        async with AsyncTLSInterceptProxy(
            default_mode="forward",
            upstream_tls=False,
            response_transformer=fail_json_responses,
        ) as proxy:
            verify = ssl.create_default_context(
                cafile=str(proxy.ca.ca_pem_path())
            )
            base = f"https://{upstream.host}:{upstream.port}"
            async with httpx.AsyncClient(
                proxy=proxy.endpoint_url, verify=verify
            ) as client:
                items = await client.get(f"{base}/items")
                readme = await client.get(f"{base}/readme")

            recorded = await proxy.next_response(timeout=1.0)

        assert items.status_code == 503
        assert items.headers["Retry-After"] == "1"
        assert readme.status_code == 200
        assert readme.text == "hello"
        # The recording holds the upstream response, not the override.
        assert recorded.status == 200
        assert recorded.body == b'{"items": []}'


if __name__ == "__main__":
    asyncio.run(main())
