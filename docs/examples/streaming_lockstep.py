"""Hold back part of a streamed body until the test releases it."""

import asyncio

import httpx

from localstub import AsyncHTTPTestServer, HTTPResponse


async def main() -> None:
    release = asyncio.Event()
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        # The server sends the first line, then waits for the event.
        server.set_default_response(
            HTTPResponse.stream([b"progress 50%\n", release, b"done\n"])
        )

        async with client.stream("GET", f"{server.url}job") as response:
            lines = response.aiter_lines()
            assert await anext(lines) == "progress 50%"

            async def read_line() -> str:
                return await anext(lines)

            # The client is now waiting, and nothing more arrives until
            # the test sets the event.
            second = asyncio.ensure_future(read_line())
            done, _ = await asyncio.wait({second}, timeout=0.2)
            assert not done

            release.set()
            assert await second == "done"


if __name__ == "__main__":
    asyncio.run(main())
