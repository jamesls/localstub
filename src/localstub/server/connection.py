"""One HTTP connection: its loop, its state, and its stream wrappers.

``HTTPConnection`` serves requests on one connection until it closes,
then publishes exactly one ``ConnectionClosed`` event.  It owns the
close decision through ``ConnectionState``: the first decision wins,
whichever side closed and for whatever reason, so later faults,
disconnects, or shutdown cannot overwrite it.

The server constructs a connection for every accepted or handed-off
stream and stays the source of truth for everything a test can change
at runtime.  The loop reads that configuration per request through
the callables in ``RequestPipeline``.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import (
    AsyncGenerator,
    AsyncIterable,
    Awaitable,
    Callable,
    Iterable,
)
from dataclasses import dataclass, field
from datetime import datetime
from functools import lru_cache
from typing import Any, NamedTuple

from localstub.forward import RawForwarder, response_allows_keep_alive
from localstub.http import stream
from localstub.http.connection import (
    ConnectionRequest,
    parse_connection_tokens,
    should_close_connection,
)
from localstub.http.exchange import (
    ClosePhase,
    CloseReason,
    ConnectionClosed,
    RecordedExchange,
)
from localstub.http.framing import content_length, is_chunked_transfer
from localstub.http.headers import HeaderItem, Headers
from localstub.http.request import (
    AsyncRequestParser,
    HTTPRequestHeaders,
    ParsedRequest,
    ParseOutcome,
    ParseStop,
    RecordedHTTPRequest,
)
from localstub.http.response import RecordedHTTPResponse
from localstub.http.responsespec import (
    AbortTransmission,
    HTTPResponse,
    Pause,
    StreamBody,
    StreamItem,
)
from localstub.http.tcp import reset_stream
from localstub.http.utils import (
    LazyBytes,
    lazy_bytes_source,
    serialize_header_line,
    set_lazy_bytes,
    status_phrase,
)
from localstub.middleware import (
    AcceptWebSocket,
    CloseConnection,
    CloseDuringRequest,
    ConnectionMeta,
    ForwardProxyResponse,
    HeaderContext,
    HeaderDecision,
    ResponderContext,
    ResponseSpec,
    SenderContext,
    SendResult,
    ServerServices,
    ensure_response_spec,
)
from localstub.recording import (
    DEFAULT_COALESCE_SIZE,
    BoundedByteBuffer,
    TrafficRecorder,
)
from localstub.server.transmission import (
    ImmediateTransmission,
    TransmissionStrategy,
)
from localstub.server.websocket import (
    PreparedAccept,
    build_session,
    prepare_accept,
)
from localstub.websocket.session import WebSocketSession

LOG = logging.getLogger(__name__)

# Largest read while parsing a request.  A read returns as soon as any
# bytes are buffered, so a large size costs a small request nothing and
# lets a large body arrive in few reads.
REQUEST_MAX_READ = 256 * 1024

Sleep = Callable[[float], Awaitable[None]]
TrackForwarder = Callable[[RawForwarder], None]
HeaderApp = Callable[[HeaderContext], Awaitable[HeaderDecision]]
ResponderApp = Callable[[ResponderContext], Awaitable[ResponseSpec]]
SenderApp = Callable[[SenderContext, ResponseSpec], Awaitable[SendResult]]
CaptureContext = Callable[[ResponderContext], None]
PublishWebSocket = Callable[[WebSocketSession], None]


class ConnectionLost(Exception):
    """Raised at a write site after a transport failure was classified.

    The close has already been decided as ``client`` by the time this
    is raised, so the loop only needs to stop; it is not an error in
    user code and is logged at debug level.
    """


@lru_cache(maxsize=128)
def _serialize_response_head(
    status: int,
    headers: tuple[HeaderItem, ...],
    body_length: int | None,
    should_close: bool,
    keep_alive_hint: str | None,
) -> bytes:
    # Cache header preparation as well as encoding, keyed on response
    # values rather than the mutable HTTPResponse object. Policy changes
    # and request-specific closure must produce different keys.
    items = list(headers)
    header_names = {name.lower() for name, _ in items}
    is_informational = 100 <= status < 200
    if is_informational or status == 204:
        items = [
            (name, value)
            for name, value in items
            if name.lower() != "content-length"
        ]
    elif body_length is not None and not header_names & {
        "content-length",
        "transfer-encoding",
    }:
        # A Transfer-Encoding header already frames the body, and RFC
        # 9112 §6.2 forbids sending Content-Length alongside it.
        items.append(("Content-Length", str(body_length)))
    if should_close:
        items = _with_connection_token(items, "close")
    elif not is_informational and keep_alive_hint is not None:
        items.append(("Keep-Alive", keep_alive_hint))
        items = _with_connection_token(items, "keep-alive")

    reason = status_phrase(status, "UNKNOWN")
    head = bytearray(f"HTTP/1.1 {status} {reason}\r\n".encode("ascii"))
    for name, value in items:
        head.extend(serialize_header_line(name, value))
    head.extend(b"\r\n")
    return bytes(head)


def _normalize_body(body_obj: bytes | str) -> bytes:
    if isinstance(body_obj, bytes):
        return body_obj
    return body_obj.encode("utf-8")


async def _stream_items(
    items: StreamBody,
) -> AsyncGenerator[StreamItem]:
    if not isinstance(items, AsyncIterable):
        for item in items:
            yield item
        return
    iterator = aiter(items)
    try:
        while True:
            # anext(), not ``async for``, which would call
            # ``__aiter__`` a second time.
            try:
                item = await anext(iterator)
            except StopAsyncIteration:
                return
            yield item
    finally:
        # Finalize a producer the stream stopped early, such as when
        # the client went away while it waited.
        if isinstance(iterator, AsyncGenerator):
            await iterator.aclose()


def _is_interim(status: int) -> bool:
    """Whether ``status`` is an interim response a final one follows.

    101 is informational but final: the connection switches protocols
    right after it and no HTTP/1.1 response follows (RFC 9110 §15.2.2).
    """
    return 100 <= status < 200 and status != 101


def _body_allowed(method: str | None, status: int) -> bool:
    """Whether a response to ``method`` with ``status`` carries a body.

    A response to HEAD and any 1xx, 204, or 304 response has no body
    on the wire whatever its headers say (RFC 9112 §6.3); writing one
    would be read as the start of the next response.
    """
    if method is not None and method.upper() == "HEAD":
        return False
    return not (100 <= status < 200 or status in {204, 304})


def _with_connection_token(
    items: list[HeaderItem],
    token: str,
) -> list[HeaderItem]:
    """Ensure ``token`` is listed in the ``Connection`` header.

    An existing header gets the token appended rather than a second
    header being emitted; an absent header is added.
    """
    for index, (name, value) in enumerate(items):
        if name.lower() != "connection":
            continue
        if token not in parse_connection_tokens(value):
            items[index] = (name, f"{value}, {token}")
        return items
    items.append(("Connection", token))
    return items


@dataclass(frozen=True)
class KeepAlivePolicy:
    """How the server treats a connection between requests.

    ``timeout`` is how long the server waits after a response for the
    first byte of the next request; ``None`` waits forever and ``0.0``
    closes right after every response.  ``max_requests`` closes after
    that many completed final responses.  ``reset`` makes timeout
    closures abortive.  ``advertise`` adds ``Keep-Alive`` hints to
    locally constructed responses that allow reuse.
    """

    timeout: float | None = None
    max_requests: int | None = None
    reset: bool = False
    advertise: bool = False

    def __post_init__(self) -> None:
        if self.timeout is not None and self.timeout < 0:
            raise ValueError("timeout must be non-negative or None")
        if self.max_requests is not None and self.max_requests < 1:
            raise ValueError("max_requests must be at least 1 or None")

    @property
    def closes_after_response(self) -> bool:
        """Whether a zero timeout closes right after every response."""
        return self.timeout is not None and self.timeout <= 0

    def keep_alive_hint(self) -> str | None:
        """The ``Keep-Alive`` header value to advertise, if any.

        The timeout is advertised only when it is an integral number
        of seconds; unset parameters are omitted, and ``None`` means
        no header at all.
        """
        if not self.advertise:
            return None
        parts: list[str] = []
        if self.timeout is not None and float(self.timeout).is_integer():
            parts.append(f"timeout={int(self.timeout)}")
        if self.max_requests is not None:
            parts.append(f"max={self.max_requests}")
        if not parts:
            return None
        return ", ".join(parts)


@dataclass(frozen=True)
class RequestPipeline:
    """Per-request configuration lookups the connection loop uses.

    Each callable is invoked when its stage runs, so changes made to
    the server between requests take effect on the next request.  The
    ``header`` builder returns ``None`` when no header middleware is
    registered, which lets the loop parse the request in one step.
    The ``sender`` builder receives the loop's terminal and returns
    ``None`` when no sender middleware wraps it. The ``responder``
    builder returns the response directly when no middleware or handler
    needs a context.
    """

    header: Callable[[], HeaderApp | None]
    responder: Callable[[CaptureContext | None], ResponderApp | ResponseSpec]
    sender: Callable[[SenderApp], SenderApp | None]
    transmission: Callable[[], TransmissionStrategy]
    keep_alive: Callable[[], KeepAlivePolicy]


@dataclass
class ConnectionState:
    """Everything a connection remembers about itself.

    ``phase`` follows the request lifecycle so a decision made from
    outside the loop, such as shutdown, can report where the connection
    was.  ``interim_responses`` (1xx other than 101) and
    ``final_response`` are reset at the start of each request; the
    counters and ``closed`` live for the connection.  ``received`` and
    ``sent`` are the bounded buffers behind the server's connection
    byte getters, or ``None`` when that retention is disabled.
    """

    client: tuple[str, int] | None
    phase: ClosePhase = "idle"
    requests_completed: int = 0
    bytes_read: int = 0
    bytes_consumed: int = 0
    bytes_written: int = 0
    interim_responses: list[RecordedHTTPResponse] = field(
        default_factory=list[RecordedHTTPResponse]
    )
    final_response: RecordedHTTPResponse | None = None
    closed: ConnectionClosed | None = None
    received: BoundedByteBuffer | None = None
    sent: BoundedByteBuffer | None = None

    def decide_close(
        self,
        reason: CloseReason,
        phase: ClosePhase,
        *,
        reset: bool,
        timestamp: datetime,
    ) -> ConnectionClosed:
        """Record the close decision if none exists; return it.

        The counters are snapshotted at the first call; a later call
        is a no-op that returns the existing event.
        """
        if self.closed is None:
            self.closed = ConnectionClosed(
                client=self.client,
                reason=reason,
                phase=phase,
                reset=reset,
                requests_completed=self.requests_completed,
                bytes_read=self.bytes_read,
                bytes_consumed=self.bytes_consumed,
                bytes_written=self.bytes_written,
                timestamp=timestamp,
            )
        return self.closed


class ConsumedByteSink:
    """Wire sink that counts consumed bytes and retains them.

    The parser feeds every byte it attributes to a request through
    here, so the counter and the retained buffer see the same bytes at
    the same call site.
    """

    def __init__(self, state: ConnectionState) -> None:
        self._state = state

    def extend(self, data: bytes | bytearray | memoryview) -> None:
        self._state.bytes_consumed += len(data)
        if self._state.received is not None:
            self._state.received.extend(data)


class CountingStreamReader:
    """Read-side counterpart of ``RecordingStreamWriter``.

    Wraps the accepted reader and feeds ``bytes_read`` on every read
    that reaches the wrapped reader.  Those reads go through
    ``localstub.http.stream``, so read-ahead an earlier consumer left
    on the wrapped reader, such as a pipelined request that
    ``HTTPRequestReader`` read past before the handoff, is served in
    stream order and counted once.  Bytes replayed against the
    wrapper itself never reach it, so they are counted once as well.
    No await separates the inner read returning from the increment,
    so a cancelled read neither loses a byte nor counts one twice.
    """

    def __init__(
        self,
        reader: stream.ByteStream,
        state: ConnectionState,
    ) -> None:
        self._reader = reader
        self._state = state

    async def read(self, n: int = -1) -> bytes:
        data = await stream.read(self._reader, n)
        self._state.bytes_read += len(data)
        return data


class RecordingStreamWriter:
    """Wrapper that records the current response and connection bytes.

    The current response is retained the same way ``BoundedByteBuffer``
    retains bytes: a write of at least ``coalesce_size`` bytes is kept
    as a chunk of its own without a copy, and smaller writes accumulate
    in a pending ``bytearray`` that is sealed into a chunk once it
    reaches ``coalesce_size``.  A body sent in one write is therefore
    returned without copying, and a body sent one byte at a time is
    joined from a bounded number of chunks rather than one per write.
    The logic is inlined here rather than delegated because this is the
    hot path for every byte the server sends.

    When ``state`` is given, every write also feeds its
    ``bytes_written`` counter at the same call site as ``sent_buffer``.
    """

    def __init__(
        self,
        writer: asyncio.StreamWriter,
        sent_buffer: BoundedByteBuffer | None = None,
        *,
        coalesce_size: int = DEFAULT_COALESCE_SIZE,
        state: ConnectionState | None = None,
    ) -> None:
        if coalesce_size < 1:
            raise ValueError(
                f"coalesce_size must be at least 1, got {coalesce_size}"
            )
        self._writer = writer
        self._sent_buffer = sent_buffer
        self._coalesce_size = coalesce_size
        self._state = state
        self._chunks: list[bytes | memoryview] = []
        self._pending = bytearray()
        self._retain = True

    @property
    def bytes_sent(self) -> bytes:
        """Return bytes written for the current response."""
        # Joined here rather than through sent_wire(), so a read neither
        # allocates a LazyBytes nor seals the pending bytes.
        if not self._pending:
            return b"".join(self._chunks)
        return b"".join((*self._chunks, self._pending))

    def sent_wire(self) -> LazyBytes:
        """Return bytes written for the current response, unjoined.

        A large write is one of the pieces as the object written, so a
        recorded response body is shared rather than copied.
        """
        if self._pending:
            self._chunks.append(bytes(self._pending))
            self._pending.clear()
        return LazyBytes(self._chunks)

    def start_response(self) -> None:
        """Start recording a new response."""
        self._chunks.clear()
        self._pending.clear()
        self._retain = True

    def stop_retaining(self) -> None:
        """Keep no more bytes of the current response.

        Later writes are still sent and counted.
        """
        self._retain = False

    def write(self, data: bytes | memoryview) -> None:
        if self._retain:
            if len(data) >= self._coalesce_size:
                if self._pending:
                    self._chunks.append(bytes(self._pending))
                    self._pending.clear()
                self._chunks.append(data)
            elif data:
                self._pending += data
                if len(self._pending) >= self._coalesce_size:
                    self._chunks.append(bytes(self._pending))
                    self._pending.clear()
        if self._sent_buffer is not None:
            self._sent_buffer.extend(data)
        if self._state is not None:
            self._state.bytes_written += len(data)
        self._writer.write(data)

    def writelines(self, data: Iterable[bytes]) -> None:
        for chunk in data:
            self.write(chunk)

    async def drain(self) -> None:
        return await self._writer.drain()

    def write_eof(self) -> None:
        self._writer.write_eof()

    def is_closing(self) -> bool:
        return self._writer.is_closing()

    def close(self) -> None:
        self._writer.close()

    def abort(self) -> None:
        """Close the transport immediately, discarding buffered data."""
        self._writer.transport.abort()

    def reset(self) -> None:
        """Request an abortive TCP close, even after writes have drained."""
        reset_stream(self._writer)

    async def wait_closed(self) -> None:
        """Wait for the transport to close.

        ``StreamWriter.wait_closed()`` awaits a future the protocol
        shares with every other waiter on the same stream, and
        cancelling a task that awaits it cancels that future for all
        of them, including a proxy that owns the stream.  The wait is
        shielded so a cancelled connection loop is the only party that
        sees the cancellation.
        """
        await asyncio.shield(self._writer.wait_closed())

    def get_extra_info(self, name: str, default: Any | None = None) -> Any:
        return self._writer.get_extra_info(name, default)


@dataclass(frozen=True)
class _ConnectionWriter:
    """Stream operations attributed to the client by the connection."""

    write_bytes: Callable[[bytes], None]
    drain_stream: Callable[[], Awaitable[None]]
    close_stream: Callable[[], None]
    wait_for_close: Callable[[], Awaitable[None]]
    reset_stream: Callable[[], None]

    def write(self, data: bytes) -> None:
        self.write_bytes(data)

    async def drain(self) -> None:
        await self.drain_stream()

    def close(self) -> None:
        self.close_stream()

    def reset(self) -> None:
        self.reset_stream()

    async def wait_closed(self) -> None:
        await self.wait_for_close()


class _Reading(NamedTuple):
    """A request read to its message boundary, ready to respond to."""

    request: RecordedHTTPRequest
    state: dict[str, Any]
    request_timestamp: datetime
    received_monotonic: float


class HTTPConnection:
    """Serve one HTTP connection and publish its close event."""

    def __init__(
        self,
        *,
        reader: CountingStreamReader,
        writer: RecordingStreamWriter,
        state: ConnectionState,
        pipeline: RequestPipeline,
        recorder: TrafficRecorder,
        services: ServerServices,
        sleep: Sleep,
        track_forwarder: TrackForwarder,
        max_body_kept: int | None = None,
        write_chunk_size: int | None = None,
        publish_websocket: PublishWebSocket | None = None,
        websocket_history_bytes: int | None = None,
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._state = state
        self._pipeline = pipeline
        self._recorder = recorder
        self._services = services
        self._sleep = sleep
        self._track_forwarder = track_forwarder
        self._max_body_kept = max_body_kept
        self._write_chunk_size = write_chunk_size
        self._sink = ConsumedByteSink(state)
        self._meta = ConnectionMeta(client=state.client)
        self._policy = KeepAlivePolicy()
        self._child: asyncio.Task[None] | None = None
        self._finalized = False
        self._sending: HTTPResponse | None = None
        # Payload chunks of the streamed body being written, if any,
        # up to ``max_body_kept`` bytes.
        self._streamed: list[bytes] = []
        self._streamed_size = 0
        # The task producing a streamed body, which runs the producer
        # on behalf of the loop.
        self._stream_task: asyncio.Task[AbortTransmission | None] | None = None
        self._final_send_close = False
        self._publish_websocket = publish_websocket
        self._websocket_history_bytes = websocket_history_bytes
        # An accept whose 101 is on the wire, waiting for its exchange
        # to be recorded before its session starts.
        self._pending_accept: PreparedAccept | None = None
        self._handshake: RecordedExchange | None = None
        self._session: WebSocketSession | None = None

    @property
    def state(self) -> ConnectionState:
        return self._state

    async def run(self) -> None:
        """Serve requests until the connection closes, then publish
        exactly one ConnectionClosed.

        The loop runs in a child task so ``shutdown()`` can interrupt
        whatever it is waiting on without cancelling this coroutine,
        which returns normally to its caller.  A cancellation that
        reaches this coroutine itself decides ``shutdown``, cancels the
        loop, finalizes, and re-raises.  The event is published as soon
        as the loop has finished; only then does this coroutine wait for
        the transport to close, which over TLS can depend on the peer.
        """
        if self._state.closed is not None:
            await self._finalize()
            return
        child = asyncio.create_task(self._serve())
        self._child = child
        try:
            await asyncio.wait({child})
        except asyncio.CancelledError:
            self._decide("shutdown", self._state.phase)
            child.cancel()
            await asyncio.wait({child})
            self._writer.abort()
            raise
        finally:
            await self._finalize()

    def shutdown(self) -> None:
        """Decide shutdown at the current phase and interrupt the loop.

        An earlier decision is preserved.  The loop's task is never
        cancelled from inside itself: a handler that shuts the server
        down only records the decision, and the loop exits after the
        current request.  A WebSocket session ends at once.  Once the
        loop has finished, only the transport
        close remains, and that is aborted rather than left waiting on
        the peer.
        """
        event = self._decide("shutdown", self._state.phase)
        session = self._session
        if session is not None and not session.ended:
            # A WebSocket ends at once, without a Close frame, even when
            # its own handler shut the server down.
            self._start_close(event)
            session.terminate(event)
        child = self._child
        if child is None or self.owns_current_task():
            return
        if child.done():
            self._writer.abort()
            return
        child.cancel()

    async def wait_finished(self) -> None:
        """Wait for the request loop to finish.

        Returns at once when the loop never started or has already
        finished.  Only the loop is awaited, not the transport close,
        which over TLS can depend on the peer.
        """
        child = self._child
        if child is not None:
            await asyncio.wait({child})

    def owns_current_task(self) -> bool:
        """Whether the calling code runs inside this connection's loop.

        A WebSocket session's handler task counts as the loop, so a
        handler that shuts the server down is not cancelled from
        inside itself.
        """
        try:
            current = asyncio.current_task()
        except RuntimeError:
            return False
        session = self._session
        if session is not None and session.owns_current_task():
            return True
        return current is not None and current in (
            self._child,
            self._stream_task,
        )

    def finalize(self) -> None:
        """Decide a close if none exists, close the writer, and publish.

        Idempotent; ``run()`` calls it, and the server calls it for a
        connection whose loop never starts.
        """
        if self._finalized:
            return
        self._finalized = True
        try:
            event = self._decide("error", self._state.phase)
        finally:
            # The writer closes even when deciding the event raises, so
            # a listener waiting on its connections is never stranded.
            if self._state.closed is None and not self._writer.is_closing():
                self._writer.close()
        if not self._writer.is_closing():
            self._start_close(event)
        self._recorder.record_connection_closed(event)

    async def _finalize(self) -> None:
        """Publish the event, then wait for the transport to close.

        Publishing comes first so a listener sees the event even when
        finishing the close depends on the peer, as a TLS shutdown does
        for a pooled client that is not reading.
        """
        self.finalize()
        try:
            await self._writer.wait_closed()
        except asyncio.CancelledError:
            self._writer.abort()
            raise
        except Exception:
            LOG.debug("Failed to close client writer", exc_info=True)

    def _decide(
        self,
        reason: CloseReason,
        phase: ClosePhase,
        *,
        reset: bool = False,
    ) -> ConnectionClosed:
        state = self._state
        if state.closed is not None:
            return state.closed
        return state.decide_close(
            reason,
            phase,
            reset=reset,
            timestamp=self._services.timestamp_provider.now(),
        )

    async def _serve(self) -> None:
        state = self._state
        try:
            while state.closed is None:
                self._policy = self._pipeline.keep_alive()
                first = await self._await_first_byte()
                if first is None:
                    break
                self._policy = self._pipeline.keep_alive()
                reading = await self._read_request(first)
                if reading is None:
                    break
                if await self._handle_request(reading):
                    break
                session = self._take_pending_session()
                if session is not None:
                    state.phase = "websocket"
                    await self._run_session(session)
                    break
            if state.closed is not None and not self._writer.is_closing():
                self._start_close(state.closed)
        except ConnectionLost:
            LOG.debug("Client connection lost", exc_info=True)
        except Exception:
            self._decide("error", state.phase)
            LOG.exception("Error in AsyncHTTPTestServer handler")

    async def _await_first_byte(self) -> bytes | None:
        """Wait for the next request's first byte.

        Returns ``None`` once the connection is to close: the keep-alive
        timer fired, or the client closed or reset while idle.  Otherwise
        pass the buffered data directly to the parser. ``read(8192)``
        returns as soon as any bytes arrive; reading just one byte would
        split buffered headers and require another read and parser feed.
        """
        state = self._state
        state.phase = "idle"
        timeout = self._policy.timeout if state.requests_completed else None
        try:
            if timeout is None or timeout <= 0:
                first = await stream.read(self._reader, 8192)
            else:
                first = await self._race_first_byte(timeout)
        except OSError as exc:
            self._decide(
                "client", "idle", reset=isinstance(exc, ConnectionResetError)
            )
            return None
        if first is None:
            self._decide("idle_timeout", "idle", reset=self._policy.reset)
            return None
        if not first:
            self._decide("client", "idle")
            return None
        state.phase = "request_headers"
        return first

    async def _race_first_byte(self, timeout: float) -> bytes | None:
        """Race the first buffered read against the injected sleep.

        Returns the data, or ``None`` when the timer won.  The loser is
        cancelled before returning; cancelling a pending read loses no
        data.  If both finish in the same turn, the byte wins.
        """
        read_task = asyncio.ensure_future(stream.read(self._reader, 8192))
        timer = asyncio.ensure_future(self._sleep(timeout))
        try:
            done, _ = await asyncio.wait(
                {read_task, timer}, return_when=asyncio.FIRST_COMPLETED
            )
        except asyncio.CancelledError:
            read_task.cancel()
            timer.cancel()
            await asyncio.gather(read_task, timer, return_exceptions=True)
            raise
        if read_task in done:
            timer.cancel()
            await asyncio.gather(timer, return_exceptions=True)
            return read_task.result()
        read_task.cancel()
        await asyncio.gather(read_task, return_exceptions=True)
        return None

    async def _read_request(self, initial_data: bytes) -> _Reading | None:
        """Read one request, running the header chain when configured.

        Returns ``None`` when the connection is to close instead of
        responding: the read stopped short, or header middleware
        decided to close.  Partial requests whose headers completed are
        recorded before returning.
        """
        state = self._state
        state.interim_responses = []
        state.final_response = None
        self._final_send_close = False
        request_state: dict[str, Any] = {}
        parser = AsyncRequestParser(
            max_read=REQUEST_MAX_READ, max_body_kept=self._max_body_kept
        )

        outcome, remaining = await parser.parse_headers(
            self._reader, self._sink, initial_data=initial_data
        )
        parsed = outcome.parsed
        if parsed is None:
            self._decide_read_stop(outcome)
            return None
        if outcome.stop is not ParseStop.COMPLETE:
            # Rejected at the header boundary, after the headers
            # completed: recorded like a body that stopped short, and
            # never shown to header middleware.
            return self._complete_reading(outcome, request_state)
        self._track_boundary(parsed)

        fault: CloseDuringRequest | None = None
        header_app = self._pipeline.header()
        if header_app is not None:
            ctx = self._header_context(
                parsed, outcome.wire_bytes, request_state
            )
            fault = await self._interruptible(
                parser, self._header_stage(header_app, ctx)
            )
        if fault is None:
            if parsed.is_complete:
                stream.unread_data(self._reader, remaining)
            else:
                outcome = await self._interruptible(
                    parser,
                    parser.continue_parse_body(
                        self._reader, remaining, self._sink
                    ),
                )
            return self._complete_reading(outcome, request_state)

        outcome = await self._interruptible(
            parser,
            parser.continue_parse_body(
                self._reader,
                remaining,
                self._sink,
                max_body_bytes=fault.after_body_bytes,
            ),
        )
        self._start_close(
            self._record_interrupted(
                outcome, "request_read", reset=fault.reset
            )
        )
        return None

    async def _interruptible[T](
        self,
        parser: AsyncRequestParser,
        step: Awaitable[T],
    ) -> T:
        """Run a read step, recording the request if the step fails.

        Shutdown interrupts the loop by cancelling it, and header
        middleware may raise.  A request whose headers already
        completed is still recorded, with the body consumed so far and
        any header-phase response, before the failure continues.
        """
        try:
            return await step
        except asyncio.CancelledError:
            self._record_interrupted(parser.snapshot(), "shutdown")
            raise
        except Exception:
            self._record_interrupted(parser.snapshot(), "error")
            raise

    def _record_interrupted(
        self,
        outcome: ParseOutcome,
        reason: CloseReason,
        *,
        reset: bool = False,
    ) -> ConnectionClosed:
        """Record a request whose read was stopped, and decide the close."""
        state = self._state
        parsed = outcome.parsed
        assert parsed is not None
        request = RecordedHTTPRequest.from_parsed(
            parsed,
            lazy_bytes_source(outcome, "wire_bytes"),
            client=state.client,
        )
        request_timestamp, _ = self._recorder.record_request(request)
        self._track_boundary(parsed)
        event = self._decide(reason, state.phase, reset=reset)
        self._record_exchange(
            request, request_timestamp, response=state.final_response
        )
        return event

    async def _header_stage(
        self,
        header_app: HeaderApp,
        ctx: HeaderContext,
    ) -> CloseDuringRequest | None:
        """Run the header chain; ``None`` means read the body and respond."""
        decision = await header_app(ctx)
        if decision is True:
            return None
        return self._header_close(decision)

    def _header_close(self, decision: HeaderDecision) -> CloseDuringRequest:
        if decision is False:
            return CloseDuringRequest()
        if isinstance(decision, CloseDuringRequest):
            return decision
        raise TypeError(f"Unhandled header decision: {decision!r}")

    def _header_context(
        self,
        parsed: ParsedRequest,
        header_wire: bytes,
        request_state: dict[str, Any],
    ) -> HeaderContext:
        partial = HTTPRequestHeaders(
            method=parsed.method,
            path=(
                parsed.url.decode("ascii", errors="replace")
                if parsed.url
                else None
            ),
            http_version=parsed.http_version,
            headers=Headers.from_raw_items(parsed.headers),
            wire_raw_bytes=header_wire,
        )

        async def send(response: HTTPResponse) -> None:
            await self._send_header_phase_response(partial, response)

        return HeaderContext(
            headers=partial,
            connection=self._meta,
            services=self._services,
            send=send,
            state=request_state,
        )

    async def _send_header_phase_response(
        self,
        partial: HTTPRequestHeaders,
        response: HTTPResponse,
    ) -> None:
        """Write a response from header middleware and file it.

        A 1xx status other than 101 is an interim response; any other
        status, 101 included, is the final response for this request,
        and a second one is a protocol violation with no sensible
        recording.  A 101 closes the connection once the request is
        read, since the server does not speak the switched protocol.
        """
        if response.body_stream is not None:
            raise ValueError("Header middleware cannot send a streamed body")
        state = self._state
        is_interim = _is_interim(response.status)
        close = False
        if not is_interim:
            if state.final_response is not None:
                raise RuntimeError(
                    "A final response was already sent for this request"
                )
            close = self._should_close_after(
                partial, response, self._completed_with_current()
            )
        writer = self._writer
        writer.start_response()
        head, wire_body = self._encode_response(
            partial.method, response, close=close
        )
        self._write(head)
        try:
            await self._write_body(wire_body)
        finally:
            # Filed even when the client goes away part way through the
            # body, with the bytes written so far.
            recorded = self._build_recorded_response(
                response, writer.sent_wire()
            )
            if is_interim:
                state.interim_responses.append(recorded)
            else:
                state.final_response = recorded
                self._final_send_close = close
        await self._drain()

    def _encode_response(
        self,
        method: str | None,
        response: HTTPResponse,
        *,
        close: bool,
    ) -> tuple[bytes, bytes]:
        """Return the response head and the body as sent on the wire."""
        body = _normalize_body(response.body)
        head = _serialize_response_head(
            response.status,
            tuple(response.headers.items()),
            None if response.body_stream is not None else len(body),
            close,
            self._policy.keep_alive_hint(),
        )
        wire_body = body if _body_allowed(method, response.status) else b""
        return head, wire_body

    def _complete_reading(
        self,
        outcome: ParseOutcome,
        request_state: dict[str, Any],
    ) -> _Reading | None:
        """Record a request read to its boundary, or the partial one."""
        state = self._state
        parsed = outcome.parsed
        assert parsed is not None
        request = RecordedHTTPRequest.from_parsed(
            parsed,
            lazy_bytes_source(outcome, "wire_bytes"),
            client=state.client,
        )
        request_timestamp, received_monotonic = self._recorder.record_request(
            request
        )
        if outcome.complete_request is not None:
            self._track_boundary(parsed)
            return _Reading(
                request, request_state, request_timestamp, received_monotonic
            )
        state.phase = "request_body"
        self._decide_read_stop(outcome)
        self._record_exchange(
            request, request_timestamp, response=state.final_response
        )
        return None

    def _decide_read_stop(self, outcome: ParseOutcome) -> None:
        """Decide the close for a request read that stopped short.

        ``_await_first_byte`` has already seen a byte of this request,
        so the phase is ``request_headers`` until the headers complete
        and ``request_body`` after.
        """
        phase: ClosePhase = (
            "request_body" if outcome.parsed is not None else "request_headers"
        )
        if outcome.stop is ParseStop.PARSE_ERROR:
            self._decide("protocol_error", phase)
        elif outcome.stop is ParseStop.READ_ERROR:
            reset = isinstance(outcome.error, ConnectionResetError)
            self._decide("client", phase, reset=reset)
        else:
            self._decide("client", phase)

    def _track_boundary(self, parsed: ParsedRequest) -> None:
        """Advance the phase once the request's headers have been read.

        A request is counted the first time it is seen at its message
        boundary, whether that is at the end of its headers or of its
        body, so a close decided at any later point reports both the
        ``response`` phase and the incremented counter.
        """
        state = self._state
        if not parsed.is_complete:
            state.phase = "request_body"
        elif state.phase != "response":
            state.requests_completed += 1
            state.phase = "response"

    def _completed_with_current(self) -> int:
        """Requests completed on this connection once the current one is."""
        state = self._state
        if state.phase == "response":
            return state.requests_completed
        return state.requests_completed + 1

    def _record_exchange(
        self,
        request: RecordedHTTPRequest,
        request_timestamp: datetime,
        *,
        response: RecordedHTTPResponse | None,
    ) -> RecordedExchange:
        state = self._state
        exchange = self._recorder.record_exchange(
            request=request,
            response=response,
            request_timestamp=request_timestamp,
            interim_responses=tuple(state.interim_responses),
            closed=state.closed,
        )
        self._sending = None
        self._streamed = []
        return exchange

    async def _handle_request(self, reading: _Reading) -> bool:
        """Respond to a complete request; return whether to close.

        The exchange is always recorded, with the close event when the
        close was decided while the exchange was in progress.
        """
        state = self._state
        state.phase = "response"
        self._sending = None
        try:
            if state.final_response is not None:
                # Header middleware already sent the final response.
                result = SendResult(
                    recorded=state.final_response,
                    should_close=self._final_send_close,
                )
            else:
                result = await self._respond(reading)
        except asyncio.CancelledError:
            self._record_failed_exchange(reading, "shutdown")
            raise
        except Exception:
            self._record_failed_exchange(reading, "error")
            raise
        if result.closed is not None:
            should_close = True
        else:
            state.phase = "after_response"
            if self._pending_accept is not None and state.closed is None:
                # Keep-alive policy stops applying once the connection
                # switches: max_requests or a zero timeout must not
                # close it between the 101 and the session.
                should_close = False
            else:
                should_close = self._apply_close_policy(result.should_close)
        exchange = self._record_exchange(
            reading.request,
            reading.request_timestamp,
            response=result.recorded,
        )
        if self._pending_accept is not None:
            self._handshake = exchange
        return should_close

    def _record_failed_exchange(
        self,
        reading: _Reading,
        reason: CloseReason,
    ) -> None:
        """Record the exchange of a request whose handling did not finish."""
        self._decide(reason, self._state.phase)
        self._record_exchange(
            reading.request,
            reading.request_timestamp,
            response=self._partial_response(),
        )

    def _partial_response(self) -> RecordedHTTPResponse | None:
        """The response being written when the exchange failed, if any."""
        if self._sending is None or not self._writer.sent_wire().parts:
            return None
        return self._build_recorded_response(
            self._sending, self._writer.sent_wire()
        )

    def _apply_close_policy(self, should_close: bool) -> bool:
        """Decide any policy close after a successful response write.

        A fault, transport failure, or shutdown decided during the
        response takes precedence and is never overwritten.
        """
        state = self._state
        policy = self._policy
        if state.closed is not None:
            return True
        if (
            policy.max_requests is not None
            and state.requests_completed >= policy.max_requests
        ):
            self._decide("max_requests", "after_response")
        elif policy.closes_after_response:
            self._decide("idle_timeout", "after_response", reset=policy.reset)
        elif should_close:
            self._decide("connection_close", "after_response")
        else:
            return False
        return True

    async def _respond(self, reading: _Reading) -> SendResult:
        request = reading.request
        sender_request = request

        def capture(ctx: ResponderContext) -> None:
            nonlocal sender_request
            sender_request = ctx.request

        sender = self._pipeline.sender(self._send_response)
        responder = self._pipeline.responder(capture)
        if callable(responder):
            response_spec = await responder(
                ResponderContext(
                    request=request,
                    connection=self._meta,
                    services=self._services,
                    state=reading.state,
                    received_monotonic=reading.received_monotonic,
                )
            )
        else:
            response_spec = responder
        if sender is None:
            return await self._send_request_response(
                sender_request, response_spec
            )
        sender_ctx = SenderContext(
            request=sender_request,
            connection=self._meta,
            services=self._services,
            state=reading.state,
        )
        return await sender(sender_ctx, response_spec)

    async def _send_response(
        self,
        ctx: SenderContext,
        response: ResponseSpec,
    ) -> SendResult:
        """Terminal of the sender chain: put one response spec on the wire."""
        return await self._send_request_response(ctx.request, response)

    async def _send_request_response(
        self,
        request: RecordedHTTPRequest,
        response: ResponseSpec,
    ) -> SendResult:
        response = ensure_response_spec(response)
        if isinstance(response, CloseConnection):
            return await self._close_response(response)
        if isinstance(response, AcceptWebSocket):
            prepared = prepare_accept(request, response)
            if isinstance(prepared, HTTPResponse):
                return await self._send_request_response(request, prepared)
            return await self._send_accept(prepared)

        writer = self._writer
        writer.start_response()
        if isinstance(response, ForwardProxyResponse):
            return await self._relay(request, response)

        self._sending = response
        should_close, abort = await self._write_response(response, request)
        recorded = self._build_recorded_response(response, writer.sent_wire())
        if abort is None:
            self._state.phase = "after_response"
            return SendResult(recorded=recorded, should_close=should_close)
        event = self._decide(
            "response_aborted", "response_body", reset=abort.reset
        )
        self._start_close(event)
        return SendResult(recorded=recorded, should_close=True, closed=event)

    async def _send_accept(self, prepared: PreparedAccept) -> SendResult:
        """Write the 101 and leave the session pending on the connection.

        The session starts only after the exchange is recorded, so
        ``next_exchange()`` resolves when the handshake completes and
        sender middleware is not held open for the whole session.
        """
        writer = self._writer
        writer.start_response()
        response = prepared.response
        self._sending = response
        head, _ = self._encode_response("GET", response, close=False)
        self._state.phase = "response_body"
        self._write(head)
        await self._drain()
        recorded = self._build_recorded_response(response, writer.sent_wire())
        self._state.phase = "after_response"
        self._pending_accept = prepared
        return SendResult(recorded=recorded, should_close=False)

    def _take_pending_session(self) -> WebSocketSession | None:
        """Build the session for a recorded 101, and publish it."""
        prepared = self._pending_accept
        handshake = self._handshake
        self._pending_accept = None
        self._handshake = None
        if prepared is None or handshake is None:
            return None
        # "The current response" would otherwise hold every frame of a
        # long session.  The 101 is recorded, so its bytes can go too.
        self._writer.start_response()
        self._writer.stop_retaining()
        session = build_session(
            prepared=prepared,
            handshake=handshake,
            reader=self._reader,
            writer=self._writer,
            consumed=self._sink,
            close=self._close_session,
            sleep=self._sleep,
            clock=self._services.clock,
            timestamp=self._services.timestamp_provider.now,
            history_size=self._recorder.buffer_size,
            history_bytes=self._websocket_history_bytes,
            write_chunk_size=self._write_chunk_size,
        )
        self._session = session
        self._recorder.record_websocket(session.recorded)
        if self._publish_websocket is not None:
            self._publish_websocket(session)
        return session

    async def _run_session(self, session: WebSocketSession) -> None:
        try:
            await session.run()
        finally:
            # Whatever stopped the session, its record ends with the
            # connection's one close event.
            session.terminate(self._decide("error", "websocket"))

    def _close_session(
        self, reason: CloseReason, reset: bool
    ) -> ConnectionClosed:
        """Decide a close the session asked for and start closing."""
        event = self._decide(reason, "websocket", reset=reset)
        self._start_close(event)
        return event

    async def _close_response(self, spec: CloseConnection) -> SendResult:
        if spec.delay > 0:
            await self._sleep(spec.delay)
        event = self._decide("close_response", "response", reset=spec.reset)
        self._start_close(event)
        return SendResult(recorded=None, should_close=True, closed=event)

    async def _relay(
        self,
        request: RecordedHTTPRequest,
        response: ForwardProxyResponse,
    ) -> SendResult:
        writer = self._writer

        def write(data: bytes) -> None:
            self._state.phase = "response_body"
            self._write(data)

        def reset() -> None:
            event = self._decide(
                "response_aborted", "response_body", reset=True
            )
            self._start_close(event)

        def close() -> None:
            event = self._decide("response_aborted", "response_body")
            self._start_close(event)

        client_writer = _ConnectionWriter(
            write_bytes=write,
            drain_stream=self._drain,
            close_stream=close,
            wait_for_close=writer.wait_closed,
            reset_stream=reset,
        )
        forwarder = response.forwarder
        # Report the forwarder before relaying: a shutdown that
        # interrupts the relay still releases the upstream, and the
        # server must know which forwarder to drain.
        self._track_forwarder(forwarder)
        result = await forwarder.forward_and_relay(
            host=response.host,
            port=response.port,
            request_wire_bytes=response.request_wire_bytes,
            client_writer=client_writer,
            request_method=response.request_method,
            upstream_tls=response.upstream_tls,
        )
        if result is None:
            return await self._send_request_response(
                request, HTTPResponse.text("Bad Gateway", status=502)
            )
        recorded = result.to_recorded_response(
            wire_raw_bytes=writer.bytes_sent,
        )
        should_close = writer.is_closing() or not response_allows_keep_alive(
            request, result
        )
        if self._state.closed is None:
            self._state.phase = "after_response"
        return SendResult(
            recorded=recorded,
            should_close=should_close,
            closed=self._state.closed,
        )

    async def _write_response(
        self,
        response: HTTPResponse,
        request: RecordedHTTPRequest,
    ) -> tuple[bool, AbortTransmission | None]:
        writer = self._writer
        should_close = self._should_close_after(
            request, response, self._state.requests_completed
        )
        body_stream = response.body_stream
        chunked = False
        if body_stream is not None:
            raw_headers = list(response.headers.raw)
            chunked = is_chunked_transfer(raw_headers)
            if (
                not chunked
                and content_length(raw_headers) is None
                and _body_allowed(request.method, response.status)
            ):
                # Close-delimited: closing is what ends the body.
                should_close = True
        head, wire_body = self._encode_response(
            request.method, response, close=should_close
        )

        if body_stream is not None:
            self._streamed = []
            self._streamed_size = 0
            self._state.phase = "response_body"
            self._write(head)
            abort = None
            if _body_allowed(request.method, response.status):
                abort = await self._write_stream(body_stream, chunked=chunked)
            await self._drain()
            return should_close, abort

        strategy = self._pipeline.transmission()
        self._state.phase = "response_body"
        if isinstance(strategy, ImmediateTransmission):
            self._write(head)
            await self._write_body(wire_body)
            await self._drain()
            return should_close, None

        self._write(head)
        client_writer = _ConnectionWriter(
            write_bytes=self._write,
            drain_stream=self._drain,
            close_stream=writer.close,
            wait_for_close=writer.wait_closed,
            reset_stream=writer.reset,
        )
        abort = await strategy.write_body(client_writer, wire_body)
        return should_close, abort

    async def _write_stream(
        self, items: StreamBody, *, chunked: bool
    ) -> AbortTransmission | None:
        """Write a streamed body while watching for the client to leave.

        A stream can wait a long time for its next item, and nothing
        is written meanwhile to show that the client is gone.  So the
        connection is read at the same time: EOF or a reset closes it
        as ``client`` and cancels the producer.  Bytes the client sends
        instead, such as a pipelined request, are kept for the next
        read, and the watch stops.
        """
        send = asyncio.ensure_future(self._send_stream(items, chunked=chunked))
        self._stream_task = send
        watch = asyncio.ensure_future(self._watch_client())
        try:
            done, _ = await asyncio.wait(
                {send, watch}, return_when=asyncio.FIRST_COMPLETED
            )
            if send not in done and watch.result():
                raise ConnectionLost("client went away during a stream")
            return await send
        finally:
            await self._finish_tasks((send, watch))
            self._stream_task = None

    @staticmethod
    async def _finish_tasks(tasks: tuple[asyncio.Task[Any], ...]) -> None:
        """Cancel *tasks* and wait until all of them have finished.

        Shutdown can cancel the loop more than once.  The wait outlasts
        every cancellation, so a producer's own cleanup completes
        before shutdown returns; the cancellation is re-raised after.
        """
        for task in tasks:
            task.cancel()
        cancelled = False
        while not all(task.done() for task in tasks):
            try:
                await asyncio.wait(tasks)
            except asyncio.CancelledError:
                cancelled = True
        for task in tasks:
            if not task.cancelled():
                task.exception()
        if cancelled:
            raise asyncio.CancelledError

    async def _watch_client(self) -> bool:
        """Return ``True`` once the client is gone, ``False`` on data."""
        try:
            data = await stream.read(self._reader, 8192)
        except OSError as exc:
            reset = isinstance(exc, ConnectionResetError)
            self._decide("client", self._state.phase, reset=reset)
            return True
        if not data:
            self._decide("client", self._state.phase)
            return True
        stream.unread_data(self._reader, data)
        return False

    async def _send_stream(
        self, items: StreamBody, *, chunked: bool
    ) -> AbortTransmission | None:
        """Write each item of a streamed body as it is produced.

        Every chunk is drained before the next item is read, so the
        client has it before a later ``Pause`` or ``asyncio.Event``.
        An ``AbortTransmission`` stops before the terminal chunk.
        """
        async with contextlib.aclosing(_stream_items(items)) as produced:
            async for item in produced:
                if isinstance(item, AbortTransmission):
                    return item
                if isinstance(item, Pause):
                    await self._sleep(item.seconds)
                    continue
                if isinstance(item, asyncio.Event):
                    await item.wait()
                    continue
                data = _normalize_body(item)
                if not data:
                    # An empty chunk would be read as the terminal chunk.
                    continue
                # A transport whose peer went away drops writes
                # silently, so check first that this chunk can still be
                # sent rather than record bytes the client never got.
                await self._drain()
                self._send_chunk(data, chunked=chunked)
                await self._drain()
        if chunked:
            self._write(b"0\r\n\r\n")
        return None

    def _send_chunk(self, data: bytes, *, chunked: bool) -> None:
        """Write one chunk, recording at most ``max_body_kept`` bytes.

        The client always gets the whole chunk.  The part past the
        limit is written after the writer stops keeping bytes, so the
        recorded wire bytes end at the same payload byte as the
        recorded body, however large the chunk.
        """
        head = b"%x\r\n" % len(data) if chunked else b""
        tail = b"\r\n" if chunked else b""
        limit = self._max_body_kept
        room = None if limit is None else limit - self._streamed_size
        if room is None or len(data) < room:
            self._write(head + data + tail)
            self._streamed.append(data)
            self._streamed_size += len(data)
            return
        if room > 0:
            self._write(head + data[:room])
            self._streamed.append(data[:room])
            self._streamed_size += room
            head = b""
        self._writer.stop_retaining()
        self._write(head + memoryview(data)[max(room, 0) :] + tail)

    async def _write_body(self, body: bytes) -> None:
        """Write a response body right after its head.

        The body is written apart from the head, so it is never copied
        and the recording can share it.  With ``write_chunk_size`` it
        goes out as slices of one memoryview, each drained before the
        next, which still copies nothing.
        """
        step = self._write_chunk_size
        if step is None or len(body) <= step:
            self._write(body)
            return
        view = memoryview(body)
        for start in range(0, len(view), step):
            self._write(view[start : start + step])
            await self._drain()

    def _write(self, data: bytes | memoryview) -> None:
        try:
            self._writer.write(data)
        except OSError as exc:
            raise self._connection_lost(exc) from exc

    async def _drain(self) -> None:
        try:
            await self._writer.drain()
        except OSError as exc:
            raise self._connection_lost(exc) from exc

    def _connection_lost(self, exc: OSError) -> ConnectionLost:
        """Classify a transport failure at a write site."""
        self._decide(
            "client",
            self._state.phase,
            reset=isinstance(exc, ConnectionResetError),
        )
        return ConnectionLost(str(exc))

    def _should_close_after(
        self,
        request: ConnectionRequest,
        response: HTTPResponse,
        completed: int,
    ) -> bool:
        """Whether the connection closes once ``response`` is written.

        ``completed`` is the number of requests completed on this
        connection once the current one is counted.
        """
        if should_close_connection(
            request,
            response_headers=response.headers,
            response_status=response.status,
        ):
            return True
        max_requests = self._policy.max_requests
        return max_requests is not None and completed >= max_requests

    def _build_recorded_response(
        self,
        response: HTTPResponse,
        wire_bytes: LazyBytes,
    ) -> RecordedHTTPResponse:
        recorded = RecordedHTTPResponse(
            response=HTTPResponse(
                status=response.status,
                headers=response.headers,
                body=(
                    _normalize_body(response.body)
                    if response.body_stream is None
                    else b"".join(self._streamed)
                ),
            ),
            reason=status_phrase(response.status),
            wire_raw_bytes=b"",
        )
        set_lazy_bytes(recorded, "wire_raw_bytes", wire_bytes)
        return recorded

    def _start_close(self, event: ConnectionClosed) -> None:
        """Begin closing the writer the way ``event`` calls for.

        A reset arms the linger option and aborts.  Shutdown does not
        wait for the peer: ``close()`` queues any TLS close_notify and
        ``abort()`` then drops the socket instead of holding the TLS
        shutdown handshake open for a peer that is not reading; on a
        flushed TCP transport the abort is a no-op.  The close is not
        awaited here; ``run()`` waits for it once the event is published.
        """
        writer = self._writer
        if event.reset:
            writer.reset()
            return
        writer.close()
        if event.reason == "shutdown":
            writer.abort()
