"""Route an unmodified HTTPS client through the proxy with env vars."""

import asyncio
import os
import sys

from localstub import AsyncHTTPTestServer, AsyncTLSInterceptProxy

# The client under test: it has no proxy or CA settings of its own.
CLIENT_SCRIPT = """
import urllib.request

with urllib.request.urlopen("https://api.example.test/widgets") as resp:
    print(resp.read().decode())
"""


async def main() -> None:
    async with (
        AsyncHTTPTestServer() as server,
        AsyncTLSInterceptProxy(server=server) as proxy,
    ):
        server.set_json_response({"source": "local stub"})

        # Values from client_env_vars() override any inherited ones.
        env = os.environ | proxy.client_env_vars()
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            CLIENT_SCRIPT,
            env=env,
            stdout=asyncio.subprocess.PIPE,
        )
        stdout, _ = await process.communicate()

        assert process.returncode == 0
        assert stdout.decode().strip() == '{"source": "local stub"}'
        request = await server.next_request(timeout=5)
        assert request.headers["host"] == "api.example.test"


if __name__ == "__main__":
    asyncio.run(main())
