"""Throttle each path separately with a custom error response."""

import asyncio
from collections.abc import Hashable

import httpx

from localstub import AsyncHTTPTestServer, HTTPResponse, RecordedHTTPRequest


def per_path(request: RecordedHTTPRequest) -> Hashable:
    # Drop the query string so /a?x=1 and /a?x=2 share a bucket.
    path, _, _ = request.target.partition("?")
    return path


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.set_json_response({"status": "ok"})
        server.set_throttle(
            rate_per_second=0.1,
            key=per_path,
            response=HTTPResponse.json(
                {"error": "SlowDown"},
                status=503,
                headers={"Retry-After": "10"},
            ),
        )

        # Each path gets its own bucket with one token.
        assert (await client.get(f"{server.url}a")).status_code == 200
        assert (await client.get(f"{server.url}b")).status_code == 200

        throttled = await client.get(f"{server.url}a")
        assert throttled.status_code == 503
        assert throttled.json() == {"error": "SlowDown"}
        assert throttled.headers["retry-after"] == "10"

        # clear_throttle() turns throttling off for later requests.
        server.clear_throttle()
        assert (await client.get(f"{server.url}a")).status_code == 200


if __name__ == "__main__":
    asyncio.run(main())
