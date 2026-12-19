"""Share one localstub server across a module and reset it per test."""

import os
import sys
from collections.abc import AsyncIterator

import httpx
import pytest
import pytest_asyncio

from localstub import (
    AsyncHTTPTestServer,
    HTTPResponse,
    ImmediateTransmission,
)

# Run every test in this module on the event loop that runs the server.
pytestmark = pytest.mark.asyncio(loop_scope="module")


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def shared_server() -> AsyncIterator[AsyncHTTPTestServer]:
    async with AsyncHTTPTestServer() as server:
        yield server


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def client(
    shared_server: AsyncHTTPTestServer,
) -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(base_url=shared_server.url) as client:
        yield client


@pytest.fixture
def server(shared_server: AsyncHTTPTestServer) -> AsyncHTTPTestServer:
    # Drop the requests recorded by earlier tests, then undo the
    # configuration an earlier test may have left behind.
    shared_server.clear_requests()
    shared_server.set_json_response({})  # Also removes a sequence.
    shared_server.handler = None
    shared_server.clear_throttle()
    shared_server.set_keep_alive()
    shared_server.set_transmission_strategy(ImmediateTransmission())
    return shared_server


async def test_list_widgets(
    server: AsyncHTTPTestServer, client: httpx.AsyncClient
) -> None:
    server.set_json_response({"widgets": []})

    response = await client.get("widgets")

    assert response.json() == {"widgets": []}
    assert len(server.requests) == 1


async def test_503_then_success(
    server: AsyncHTTPTestServer, client: httpx.AsyncClient
) -> None:
    server.set_response_sequence([
        HTTPResponse(status=503),
        HTTPResponse.json({"id": 1}),
    ])

    statuses = [(await client.get("widgets/1")).status_code for _ in range(2)]

    assert statuses == [503, 200]
    assert len(server.requests) == 2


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
