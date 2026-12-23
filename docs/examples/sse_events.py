"""Serve server-sent events to test an SSE or token-streaming client."""

import asyncio
import json

import httpx

from localstub import AsyncHTTPTestServer, HTTPResponse, Pause


async def read_events(
    client: httpx.AsyncClient, url: str
) -> list[tuple[str | None, str]]:
    """Collect (event name, data) pairs from an event stream."""
    events: list[tuple[str | None, str]] = []
    name: str | None = None
    data: list[str] = []
    async with client.stream("GET", url) as response:
        assert response.headers["Content-Type"] == "text/event-stream"
        async for line in response.aiter_lines():
            if line.startswith("event: "):
                name = line.removeprefix("event: ")
            elif line.startswith("data: "):
                data.append(line.removeprefix("data: "))
            elif not line and data:
                events.append((name, "\n".join(data)))
                name = None
                data = []
    return events


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        httpx.AsyncClient() as client,
    ):
        server.set_default_response(
            HTTPResponse.sse([
                ("message_start", {"id": "msg_1"}),
                Pause(0.01),
                ("delta", {"text": "Hello"}),
                ("delta", {"text": ", world"}),
                (None, "[DONE]"),
            ])
        )

        # The events are encoded once, so every request gets them all.
        for _ in range(2):
            events = await read_events(client, f"{server.url}v1/chat")
            names = [name for name, _ in events]
            assert names == ["message_start", "delta", "delta", None]

            assert json.loads(events[1][1]) == {"text": "Hello"}
            assert events[-1] == (None, "[DONE]")


if __name__ == "__main__":
    asyncio.run(main())
