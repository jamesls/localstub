"""Show the order in which the server picks a response."""

import asyncio

import httpx

from localstub import (
    AsyncHTTPTestServer,
    HTTPResponse,
    ResponderContext,
    ResponderNext,
    ResponseSpec,
)


async def admin_only(
    ctx: ResponderContext, call_next: ResponderNext
) -> ResponseSpec:
    # Responder middleware runs first and sees every request.
    if ctx.request.target == "/admin":
        return HTTPResponse.text("forbidden", status=403)
    return await call_next()


def widgets_route(ctx: ResponderContext) -> ResponseSpec:
    return HTTPResponse.json({"from": "route"})


def fallback_handler(ctx: ResponderContext) -> ResponseSpec:
    return HTTPResponse.json({"from": "handler"})


async def main() -> None:
    async with AsyncHTTPTestServer() as server:
        server.use(admin_only)
        server.set_json_response({"from": "default"})
        server.set_response_sequence([HTTPResponse.text("busy", status=503)])
        server.add_route("GET", "/widgets", widgets_route)
        server.handler = fallback_handler

        async with httpx.AsyncClient(base_url=server.url) as client:
            # Middleware answers, so the sequence item isn't used.
            admin = await client.get("/admin")
            # The sequence runs before routes, so it answers this one.
            first = await client.get("/widgets")
            # The sequence has run out, so the route answers.
            second = await client.get("/widgets")
            # No route matches, so the handler answers.
            other = await client.get("/other")
            # The new setting applies from the next request.
            server.handler = None
            default = await client.get("/other")

        assert admin.status_code == 403
        assert first.status_code == 503
        assert second.json() == {"from": "route"}
        assert other.json() == {"from": "handler"}
        # set_response_sequence() replaced the default set above with {}.
        assert default.json() == {}
        assert len(server.requests) == 5


if __name__ == "__main__":
    asyncio.run(main())
