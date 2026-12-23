"""Log what the server sent for each request, including closes."""

import asyncio

import httpx

from localstub import (
    AsyncHTTPTestServer,
    CloseConnection,
    HTTPResponse,
    ResponseSpec,
    SenderContext,
    SenderNext,
    SendResult,
)


class SendLog:
    def __init__(self) -> None:
        self.entries: list[tuple[str, int | None]] = []

    async def __call__(
        self,
        ctx: SenderContext,
        response: ResponseSpec,
        call_next: SenderNext,
    ) -> SendResult:
        # call_next() writes the response and returns once it is sent.
        result = await call_next(response)
        # recorded is None when nothing was sent, as for CloseConnection.
        status = None if result.recorded is None else result.recorded.status
        self.entries.append((ctx.request.target, status))
        return result


async def main() -> None:
    log = SendLog()
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.use_sender(log)
        server.set_response_sequence([
            CloseConnection(),
            HTTPResponse.json({"ok": True}),
        ])

        try:
            await client.get(f"{server.url}first")
        except httpx.TransportError:
            pass
        else:
            raise AssertionError("expected the connection to close")

        response = await client.get(f"{server.url}second")
        assert response.json() == {"ok": True}

    assert log.entries == [("/first", None), ("/second", 200)]


if __name__ == "__main__":
    asyncio.run(main())
