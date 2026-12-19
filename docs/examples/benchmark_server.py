"""Serve an 8 MiB object for benchmarks with bounded server memory."""

import asyncio
import sys

import httpx

from localstub import AsyncHTTPTestServer, HTTPResponse

OBJECT = bytes(8 * 1024 * 1024)


async def main() -> None:
    # With --serve, listen on port 8080 until stopped. Without it, send
    # one request to check the endpoint and exit.
    serve = "--serve" in sys.argv[1:]
    async with AsyncHTTPTestServer(
        port=8080 if serve else 0,
        recording_buffer_size=1,
        max_connection_bytes=0,
        max_recorded_body_bytes=1024,
        default_response=HTTPResponse.raw(OBJECT),
    ) as server:
        if serve:
            print(f"listening on {server.url}")
            await asyncio.Event().wait()
        else:
            async with httpx.AsyncClient() as client:
                response = await client.get(server.url)
            assert response.status_code == 200
            assert len(response.content) == len(OBJECT)


if __name__ == "__main__":
    asyncio.run(main())
