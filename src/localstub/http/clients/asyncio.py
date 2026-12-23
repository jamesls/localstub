from __future__ import annotations

import asyncio
import logging
from typing import Self

from localstub.http.client import HTTPClientError
from localstub.http.clients.pool import (
    DEFAULT_IDLE_TIMEOUT,
    DEFAULT_MAX_CONNECTIONS_PER_ORIGIN,
    DEFAULT_MAX_IDLE_CONNECTIONS,
    ConnectionPool,
    Origin,
    PooledConnection,
)
from localstub.http.connection import response_allows_reuse
from localstub.http.headers import Headers
from localstub.http.request import HTTPRequest
from localstub.http.response import AsyncMultiResponseParser, ParsedResponse
from localstub.http.responsespec import HTTPResponse
from localstub.http.upstream import open_upstream_connection
from localstub.http.uri import ParsedURI
from localstub.http.utils import serialize_header_line

LOG = logging.getLogger(__name__)

DEFAULT_CONNECT_TIMEOUT = 30.0
DEFAULT_READ_TIMEOUT = 300.0

# The methods RFC 9110 §9.2.2 lets a client resend automatically.
_IDEMPOTENT_METHODS = frozenset({
    "GET",
    "HEAD",
    "OPTIONS",
    "TRACE",
    "PUT",
    "DELETE",
})


class _NoResponseError(HTTPClientError):
    """The connection failed before any byte of a response arrived."""


def _serialize_request(request: HTTPRequest, uri: ParsedURI) -> bytes:
    """Serialize *request* to origin-form HTTP/1.1 wire bytes.

    Host and Content-Length are generated here; the caller guarantees
    the request headers are already free of them (adapter contract).
    No Connection header is sent: HTTP/1.1 persistence is the default.
    """
    head = bytearray(
        f"{request.method} {uri.path or '/'} HTTP/1.1\r\n".encode("ascii")
    )
    head.extend(serialize_header_line("Host", uri.authority))
    for name, value in request.headers.items():
        head.extend(serialize_header_line(name, value))
    if request.body is not None:
        head.extend(
            serialize_header_line("Content-Length", str(len(request.body)))
        )
    head.extend(b"\r\n")
    return bytes(head) + (request.body or b"")


def _retrieve_exception[T](task: asyncio.Future[T]) -> None:
    """Mark an abandoned task's outcome as seen, so asyncio does not
    log "exception was never retrieved" for it."""
    if not task.cancelled():
        task.exception()


def _to_http_response(parsed: ParsedResponse) -> HTTPResponse:
    return HTTPResponse(
        status=parsed.status_code or 0,
        headers=Headers.from_raw_items(parsed.headers),
        body=parsed.body,
    )


class AsyncioClient:
    """Built-in HTTPClient backed by asyncio streams.

    Uses machinery this package already owns: asyncio stream
    connections with truststore-verified TLS and the httptools-backed
    response parser.  No third-party HTTP client library.

    Upstream connections are pooled per origin and reused across
    sequential ``send()`` calls; a connection is closed on any error,
    timeout, or ambiguity about its stream position.  No redirects,
    cookies, or content decoding.  The response is read while the
    request is still being written, so an upstream that answers early,
    say with 413 to a large upload, and then closes or resets the
    connection still gets its response to the caller.

    The one retry: when a reused connection fails before any byte of a
    response arrives, usually because the upstream's keep-alive
    timeout closed it as the request went out, an idempotent request
    is sent once more on a newly opened connection.  ``aclose()``
    (or use as an async context manager) closes the pool; lifecycle
    belongs to whoever constructed the client.
    """

    def __init__(
        self,
        *,
        connect_timeout: float | None = DEFAULT_CONNECT_TIMEOUT,
        read_timeout: float | None = DEFAULT_READ_TIMEOUT,
        verify_tls: bool = True,
        max_read: int = 8192,
        max_connections_per_origin: int = DEFAULT_MAX_CONNECTIONS_PER_ORIGIN,
        max_idle_connections: int = DEFAULT_MAX_IDLE_CONNECTIONS,
        idle_timeout: float | None = DEFAULT_IDLE_TIMEOUT,
    ) -> None:
        self._connect_timeout = connect_timeout
        self._read_timeout = read_timeout
        self._verify_tls = verify_tls
        self._max_read = max_read
        self._pool = ConnectionPool(
            self._open_connection,
            max_connections_per_origin=max_connections_per_origin,
            max_idle_connections=max_idle_connections,
            idle_timeout=idle_timeout,
            parser_factory=self._create_parser,
        )

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Close the connection pool and its idle connections."""
        await self._pool.aclose()

    async def send(self, request: HTTPRequest) -> HTTPResponse:
        uri = request.target_uri
        if uri is None:
            raise HTTPClientError(
                f"request target is not absolute-form: {request.target!r}"
            )
        origin = Origin.from_uri(uri)
        wire = _serialize_request(request, uri)
        may_resend = request.method in _IDEMPOTENT_METHODS
        fresh = False
        while True:
            connection = await self._acquire(origin, uri, fresh=fresh)
            try:
                return await self._exchange(
                    connection, uri, request.method, wire
                )
            except _NoResponseError:
                # A fresh connection is never reused, so this allows
                # exactly one resend.
                if not (may_resend and connection.reused):
                    raise
            # Other idle connections to this origin have likely gone
            # stale the same way; don't spend the one resend on one.
            fresh = True
            LOG.debug(
                "Resending %s to %s:%d: a reused connection closed "
                "before any response arrived",
                request.method,
                uri.host,
                uri.port,
            )

    async def _acquire(
        self, origin: Origin, uri: ParsedURI, *, fresh: bool
    ) -> PooledConnection:
        try:
            async with asyncio.timeout(self._connect_timeout):
                return await self._pool.acquire(origin, fresh=fresh)
        except (TimeoutError, OSError) as exc:
            raise HTTPClientError(
                f"failed to connect to {uri.host}:{uri.port}: {exc}"
            ) from exc

    async def _exchange(
        self,
        connection: PooledConnection,
        uri: ParsedURI,
        method: str,
        wire: bytes,
    ) -> HTTPResponse:
        reusable = False
        try:
            async with asyncio.timeout(self._read_timeout):
                parsed, request_sent = await self._send_and_read(
                    connection, uri, method, wire
                )
            reusable = (
                request_sent
                and response_allows_reuse(parsed)
                and not connection.parser.has_buffered_data
            )
            return _to_http_response(parsed)
        except (TimeoutError, OSError) as exc:
            raise HTTPClientError(
                f"exchange with {uri.host}:{uri.port} failed: {exc}"
            ) from exc
        finally:
            await self._pool.release(connection, reusable=reusable)

    async def _send_and_read(
        self,
        connection: PooledConnection,
        uri: ParsedURI,
        method: str,
        wire: bytes,
    ) -> tuple[ParsedResponse, bool]:
        """Write the request while reading the response.

        Returns the final response and whether the whole request was
        written.  Reading starts before the write finishes because an
        upstream may answer early and then close or reset the
        connection.  Once asyncio sees the write fail, the stream
        reader raises that error rather than return bytes it already
        holds, so a response that is not read while it arrives is
        lost.  An early final response ends the exchange without
        waiting for the rest of the request to be written; the caller
        must not reuse that connection.
        """
        reading = asyncio.ensure_future(
            self._read_final_response(connection, method)
        )
        connection.writer.write(wire)
        writing = asyncio.ensure_future(connection.writer.drain())
        try:
            await asyncio.wait(
                (reading, writing), return_when=asyncio.FIRST_COMPLETED
            )
            if not writing.done():
                # The upstream answered, or failed, mid-upload.
                return await reading, False
            write_error = writing.exception()
            if write_error is None:
                return await reading, True
            # A response that arrived before the write failed is the
            # outcome; only a silent failure may be resent.
            try:
                return await reading, False
            except _NoResponseError:
                raise _NoResponseError(
                    f"exchange with {uri.host}:{uri.port} failed: "
                    f"{write_error}"
                ) from write_error
        finally:
            for task in (reading, writing):
                task.cancel()
                task.add_done_callback(_retrieve_exception)

    async def _open_connection(
        self, origin: Origin
    ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        return await open_upstream_connection(
            origin.host,
            origin.port,
            use_tls=origin.scheme == "https",
            verify=self._verify_tls,
        )

    def _create_parser(self) -> AsyncMultiResponseParser:
        return AsyncMultiResponseParser(max_read=self._max_read)

    async def _read_final_response(
        self,
        connection: PooledConnection,
        request_method: str,
    ) -> ParsedResponse:
        received_interim = False
        while True:
            parsed, wire = await connection.parser.next_response(
                connection.reader, request_method
            )
            if parsed is None:
                if not wire and not received_interim:
                    raise _NoResponseError(
                        "upstream closed the connection without responding"
                    )
                raise HTTPClientError("failed to parse upstream response")
            status = parsed.status_code or 0
            if status >= 200:
                return parsed
            received_interim = True
            LOG.debug(
                "Skipping 1xx informational response (%d) while "
                "waiting for the final response",
                status,
            )
