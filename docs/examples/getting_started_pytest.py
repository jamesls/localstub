"""Run the getting-started test under pytest with a server fixture."""

# --8<-- [start:test]
from collections.abc import AsyncIterator

import httpx
import pytest_asyncio

from localstub import AsyncHTTPTestServer


@pytest_asyncio.fixture
async def server() -> AsyncIterator[AsyncHTTPTestServer]:
    async with AsyncHTTPTestServer() as server:
        yield server


async def test_status(server: AsyncHTTPTestServer) -> None:
    server.set_json_response({"status": "ok"})

    async with httpx.AsyncClient() as client:
        response = await client.get(f"{server.url}status")

    assert response.json() == {"status": "ok"}
    request = server.last_request
    assert request is not None
    assert request.method == "GET"
    assert request.target == "/status"


# --8<-- [end:test]


if __name__ == "__main__":
    # Run this file's test with the pytest settings shown on the page,
    # ignoring any pytest config in parent directories. In your own
    # project, run `pytest` instead.
    import os
    import sys

    import pytest

    sys.exit(
        pytest.main([
            __file__,
            "-c",
            os.devnull,
            "--rootdir",
            os.path.dirname(__file__),
            "-p",
            "no:cacheprovider",
            "-o",
            "asyncio_mode=auto",
            "-o",
            "asyncio_default_fixture_loop_scope=function",
            "-W",
            "ignore::pytest.PytestAssertRewriteWarning",
        ])
    )
