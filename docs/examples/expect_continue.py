"""Answer Expect: 100-continue before the server reads the body."""

import asyncio

import httpx

from localstub import (
    AsyncHTTPTestServer,
    HeaderContext,
    HeaderDecision,
    HeaderNext,
    HTTPResponse,
    ResponderContext,
)

MAX_UPLOAD = 1024


async def expect_continue(
    ctx: HeaderContext, call_next: HeaderNext
) -> HeaderDecision:
    headers = ctx.headers.headers
    if headers.get("Expect", "").lower() != "100-continue":
        return await call_next()
    # This checks the declared Content-Length only.  A chunked upload
    # has no Content-Length, so it isn't size-checked here.
    if int(headers.get("Content-Length", "0")) > MAX_UPLOAD:
        # A final response sent here is the request's response: routes
        # and the handler don't run.
        await ctx.send(HTTPResponse.json({"error": "too large"}, status=413))
    else:
        # A 1xx response is interim: the request continues as usual.
        await ctx.send(HTTPResponse(status=100))
        ctx.state["continued"] = True
    return await call_next()


stored: list[str] = []


def store(ctx: ResponderContext) -> HTTPResponse:
    stored.append(ctx.request.target)
    # ctx.state is the same dict the header middleware wrote to.
    return HTTPResponse.json(
        {"continued": ctx.state.get("continued", False)}, status=201
    )


async def main() -> None:
    async with (
        AsyncHTTPTestServer(handler=store) as server,
        httpx.AsyncClient() as client,
    ):
        server.use_headers(expect_continue)
        expect = {"Expect": "100-continue"}

        response = await client.put(
            f"{server.url}small", content=b"x" * 100, headers=expect
        )
        assert response.status_code == 201
        assert response.json() == {"continued": True}

        exchange = await server.next_exchange(timeout=5)
        [interim] = exchange.interim_responses
        assert interim.wire_raw_bytes == b"HTTP/1.1 100 Continue\r\n\r\n"

        response = await client.put(
            f"{server.url}large", content=b"x" * 5000, headers=expect
        )
        assert response.status_code == 413

        exchange = await server.next_exchange(timeout=5)
        assert exchange.interim_responses == ()
        assert exchange.response is not None
        assert exchange.response.status == 413
        # The header chain returned True (from call_next()), so the
        # server read and recorded the body httpx sent anyway.
        assert exchange.request.body_complete is True
        assert exchange.request.body == b"x" * 5000
        # The 413 was the final response, so store never ran for it.
        assert stored == ["/small"]


if __name__ == "__main__":
    asyncio.run(main())
