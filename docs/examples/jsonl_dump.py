"""Save recorded traffic to JSON Lines files for later inspection."""

import asyncio
import base64
import json
import tempfile
from pathlib import Path
from typing import Any

import httpx

from localstub import (
    AsyncHTTPTestServer,
    RecordedHTTPRequest,
    dump_server_traffic_jsonl,
    record_traffic_jsonl,
)


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    lines = path.read_text(encoding="utf-8").splitlines()
    return [json.loads(line) for line in lines]


def is_health_check(request: RecordedHTTPRequest) -> bool:
    return request.target == "/healthz"


async def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        snapshot = Path(tmp) / "snapshot.jsonl"
        live = Path(tmp) / "live.jsonl"

        async with (
            AsyncHTTPTestServer() as server,
            httpx.AsyncClient() as client,
        ):
            server.set_json_response({"ok": True})

            # Write each exchange to live.jsonl as it completes.
            with record_traffic_jsonl(server, live, exclude=is_health_check):
                await client.post(f"{server.url}items", content=b"n=1")
                await client.get(f"{server.url}healthz")

            # Write the exchanges the server holds now, in one call.
            written = dump_server_traffic_jsonl(server, snapshot)
            assert written == 2

        live_records = read_jsonl(live)
        assert [r["request"]["path"] for r in live_records] == ["/items"]

        record = read_jsonl(snapshot)[0]
        assert record["request"]["method"] == "POST"
        assert record["request"]["body"] == "n=1"
        assert record["response"]["status"] == 200
        assert record["response"]["body"] == '{"ok": true}'

        # raw_wire_bytes holds the exact bytes, base64-encoded.
        wire = base64.b64decode(record["request"]["raw_wire_bytes"])
        assert wire.startswith(b"POST /items HTTP/1.1\r\n")


if __name__ == "__main__":
    asyncio.run(main())
