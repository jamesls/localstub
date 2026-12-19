"""Give each pytest test its own localstub server through a fixture."""

import os
import sys
from collections.abc import AsyncIterator

import httpx
import pytest
import pytest_asyncio

from localstub import AsyncHTTPTestServer, HTTPResponse


@pytest_asyncio.fixture
async def server() -> AsyncIterator[AsyncHTTPTestServer]:
    async with AsyncHTTPTestServer() as server:
        yield server


async def test_get_widget(server: AsyncHTTPTestServer) -> None:
    server.set_json_response({"id": 1, "name": "gear"})

    async with httpx.AsyncClient(base_url=server.url) as client:
        response = await client.get("widgets/1")

    assert response.json() == {"id": 1, "name": "gear"}
    assert server.last_request is not None
    assert server.last_request.target == "/widgets/1"


async def test_server_error(server: AsyncHTTPTestServer) -> None:
    server.set_default_response(HTTPResponse(status=500))

    async with httpx.AsyncClient(base_url=server.url) as client:
        response = await client.get("widgets/1")

    assert response.status_code == 500
    # A fresh server per test: the previous test's request is not here.
    assert len(server.requests) == 1


if __name__ == "__main__":
    # Run this file's tests with the pytest settings shown on this page,
    # ignoring any pytest config in parent directories.  In your own
    # project, run `pytest` instead.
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
