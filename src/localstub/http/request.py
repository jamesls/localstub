from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass, field, replace
from enum import Enum, auto
from typing import Any, NamedTuple, Protocol

from httptools.parser import (
    HttpParserError,
    HttpParserUpgrade,
    HttpRequestParser,
)

from localstub.http import stream
from localstub.http.framing import (
    HEADER_TERMINATOR,
    ChunkPayloadScan,
    ChunkScanError,
    content_length,
    is_chunked_transfer,
    scan_chunk_payloads,
)
from localstub.http.headers import HeaderItem, Headers
from localstub.http.stream import ByteStream
from localstub.http.uri import ParsedURI, parse_absolute_uri
from localstub.http.utils import (
    LazyBytes,
    lazy_bytes_fields,
    replace_keeping_lazy,
    set_lazy_bytes,
)

LOG = logging.getLogger(__name__)


class Writer(Protocol):
    """Minimal StreamWriter interface for extracting client info."""

    def get_extra_info(self, name: str, default: Any | None = None) -> Any: ...


class WireSink(Protocol):
    """Anything that can accumulate raw wire bytes.

    Satisfied by ``bytearray`` and by bounded buffers that own their
    retention policy.  The parser only ever appends to it.
    """

    def extend(self, data: bytes | bytearray | memoryview, /) -> None: ...


def client_address(writer: Writer) -> tuple[str, int] | None:
    """Extract the client ``(host, port)`` from a writer's peername."""
    peer: tuple[object, ...] | str | None = writer.get_extra_info("peername")
    match peer:
        case (str() as host, int() as port, *_):
            return (host, port)
        case _:
            return None


_FRAMING_HEADERS = frozenset({"content-length", "transfer-encoding"})


def _semantic_header_items(headers: Headers) -> tuple[HeaderItem, ...]:
    """Header items with framing headers removed, for value equality."""
    return tuple(
        (name, value)
        for name, value in headers.items()
        if name.lower() not in _FRAMING_HEADERS
    )


@dataclass(frozen=True, eq=False)
class HTTPRequest:
    """An HTTP request: what RFC 9110 says a request is, nothing else.

    ``target`` is the request-target from the request line: origin-form
    ("/v1/items?x=1") or absolute-form ("http://host/...").

    ``body`` distinguishes no content (``None``, no content headers at
    all) from empty content (``b""``, e.g. ``Content-Length: 0``).

    Equality is semantic: the framing headers ``Content-Length`` and
    ``Transfer-Encoding`` are excluded from comparison and hashing, so
    two requests compare equal even if one arrived chunked and one with
    Content-Length.  Framing evidence lives on ``RecordedHTTPRequest``.
    """

    method: str
    target: str
    headers: Headers = field(default_factory=Headers.empty)
    body: bytes | None = None

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, HTTPRequest):
            return NotImplemented
        return (
            self.method == other.method
            and self.target == other.target
            and self.body == other.body
            and _semantic_header_items(self.headers)
            == _semantic_header_items(other.headers)
        )

    def __hash__(self) -> int:
        return hash((
            self.method,
            self.target,
            self.body,
            _semantic_header_items(self.headers),
        ))

    @property
    def text(self) -> str:
        """Return the body decoded as UTF-8 with replacement."""
        if self.body is None:
            return ""
        return self.body.decode("utf-8", errors="replace")

    @property
    def json_body(self) -> Any:
        """The body parsed as JSON, or ``None`` if absent or empty.

        Raises ``json.JSONDecodeError`` if the body isn't valid JSON,
        and ``UnicodeDecodeError`` if it isn't text in UTF-8, UTF-16,
        or UTF-32.  Both are ``ValueError`` subclasses.
        """
        if not self.body:
            return None
        return json.loads(self.body)

    @property
    def is_proxy_request(self) -> bool:
        """Return True if this is a forward proxy request (absolute-form URI).

        Forward proxy requests have the full URL in the request line,
        e.g., GET http://example.com/path HTTP/1.1. URI schemes are
        case-insensitive.
        """
        return self.target[:8].lower().startswith(("http://", "https://"))

    @property
    def target_uri(self) -> ParsedURI | None:
        """Parse and return URI components if absolute-form, else None.

        Returns:
            ParsedURI with scheme, host, port, path for absolute-form URIs,
            or None for origin-form URIs (e.g., "/path").
        """
        return parse_absolute_uri(self.target)

    @property
    def effective_path(self) -> str:
        """Return the path portion for routing.

        For absolute-form URIs (e.g., "http://example.com/foo?bar=1"),
        returns just the path and query string ("/foo?bar=1").

        For origin-form URIs (e.g., "/foo"), returns the target as-is.

        This is useful for route matching where you want
        add_route("GET", "/foo", handler) to match both origin-form
        and absolute-form requests.
        """
        if not self.target:
            return "/"
        uri = self.target_uri
        if uri is not None:
            return uri.path
        return self.target


def _share_body(
    wire: bytes | LazyBytes,
    body_parts: list[bytes],
    body: bytes | None,
) -> bytes | LazyBytes:
    """Point the body section of *wire* at the joined *body*.

    A Content-Length body is attributed to the wire as the very pieces
    delivered as body parts, so when the wire ends with those same
    objects its tail is the body byte for byte.  Referencing the
    joined body instead lets the recording hold the body once.
    """
    if not isinstance(wire, LazyBytes) or not body_parts or body is None:
        return wire
    count = len(body_parts)
    tail = wire.parts[-count:]
    if len(tail) != count or any(
        part is not piece for part, piece in zip(tail, body_parts, strict=True)
    ):
        return wire
    return LazyBytes((*wire.parts[:-count], body))


def _parsed_body(parsed: ParsedRequest) -> bytes | None:
    """Map a parsed body to HTTPRequest.body semantics (absent → None)."""
    if parsed.body_parts:
        return parsed.body
    if is_chunked_transfer(parsed.headers):
        return b""
    if content_length(parsed.headers) is not None:
        return b""
    return None


@lazy_bytes_fields("wire_raw_bytes")
@dataclass(frozen=True)
class RecordedHTTPRequest:
    """An HTTPRequest we witnessed on the wire, plus the evidence.

    ``request`` carries the current semantics (middleware rewrites
    included); ``as_received`` carries the semantics exactly as parsed
    off the wire.  ``wire_raw_bytes`` is *exactly* what came off the
    wire, including:
      - request line
      - headers
      - the blank line
      - body bytes (including chunk framing for chunked requests)

    Reads delegate to ``request``; writes (``with_method`` etc.) rebuild
    ``request`` while ``as_received`` and the wire evidence never change
    after construction.

    ``body_complete`` is ``False`` when the request was recorded before
    its body reached the message boundary: the server stopped reading
    it, the client disconnected, or the body failed to parse.  The
    ``body`` is then the payload prefix consumed before the close and
    ``wire_raw_bytes`` the wire prefix including framing.  It is a fact
    about the observation, not the message, so it lives here and not on
    ``HTTPRequest``.

    ``full_body_size`` is set only when the server's
    ``max_recorded_body_bytes`` kept a prefix of a longer body: it is
    the number of payload bytes received, while ``body`` holds the
    kept prefix and ``wire_raw_bytes`` the wire bytes up to the same
    payload byte, so any later chunk framing and trailers are absent.
    It is ``None`` whenever ``body`` holds every payload byte received.
    """

    request: HTTPRequest
    as_received: HTTPRequest
    wire_raw_bytes: bytes
    http_version: str
    client: tuple[str, int] | None = None
    body_complete: bool = True
    full_body_size: int | None = None

    @classmethod
    def from_parsed(
        cls,
        parsed: ParsedRequest,
        wire_raw_bytes: bytes | LazyBytes,
        *,
        client: tuple[str, int] | None = None,
        writer: Writer | None = None,
    ) -> RecordedHTTPRequest:
        target = (
            parsed.url.decode("ascii", errors="replace")
            if parsed.url is not None
            else ""
        )
        if client is None and writer is not None:
            client = client_address(writer)

        body = _parsed_body(parsed)
        kept = len(body) if body is not None else 0
        request = HTTPRequest(
            method=parsed.method or "",
            target=target,
            headers=Headers.from_raw_items(parsed.headers),
            body=body,
        )
        recorded = cls(
            request=request,
            as_received=request,
            wire_raw_bytes=b"",
            http_version=parsed.http_version or "",
            client=client,
            body_complete=parsed.is_complete,
            full_body_size=(
                parsed.body_size if parsed.body_size > kept else None
            ),
        )
        set_lazy_bytes(
            recorded,
            "wire_raw_bytes",
            _share_body(wire_raw_bytes, parsed.body_parts, body),
        )
        return recorded

    @property
    def method(self) -> str:
        return self.request.method

    @property
    def target(self) -> str:
        return self.request.target

    @property
    def headers(self) -> Headers:
        return self.request.headers

    @property
    def body(self) -> bytes | None:
        return self.request.body

    @property
    def text(self) -> str:
        return self.request.text

    @property
    def json_body(self) -> Any:
        return self.request.json_body

    @property
    def is_proxy_request(self) -> bool:
        return self.request.is_proxy_request

    @property
    def target_uri(self) -> ParsedURI | None:
        return self.request.target_uri

    @property
    def effective_path(self) -> str:
        return self.request.effective_path

    def with_method(self, method: str) -> RecordedHTTPRequest:
        return replace_keeping_lazy(
            self,
            "wire_raw_bytes",
            request=replace(self.request, method=method),
        )

    def with_target(self, target: str) -> RecordedHTTPRequest:
        return replace_keeping_lazy(
            self,
            "wire_raw_bytes",
            request=replace(self.request, target=target),
        )

    def with_headers(self, headers: Headers) -> RecordedHTTPRequest:
        return replace_keeping_lazy(
            self,
            "wire_raw_bytes",
            request=replace(self.request, headers=headers),
        )

    @property
    def wire_body_bytes(self) -> bytes:
        """Return request body bytes as they appeared on the wire.

        For chunked uploads this includes the original chunk
        framing and any trailer bytes.
        """
        header_end = self.wire_raw_bytes.find(b"\r\n\r\n")
        if header_end == -1:
            return self.as_received.body or b""

        return self.wire_raw_bytes[header_end + 4 :]


@dataclass(frozen=True)
class HTTPRequestHeaders:
    """Partial request available after headers are parsed, before body."""

    method: str | None
    path: str | None
    http_version: str | None
    headers: Headers
    wire_raw_bytes: bytes


@dataclass
class ParsedRequest:
    """Intermediate representation of a parsed HTTP request."""

    method: str | None = None
    url: bytes | None = None
    http_version: str | None = None
    headers: list[tuple[bytes, bytes]] = field(
        default_factory=list[tuple[bytes, bytes]]
    )
    body_parts: list[bytes] = field(default_factory=list[bytes])
    is_complete: bool = False
    headers_complete: bool = False
    # Payload bytes received, including any past the protocol's
    # ``max_body_kept`` that were left out of ``body_parts``.
    body_size: int = 0

    @property
    def body(self) -> bytes:
        """Return the complete body as bytes."""
        return b"".join(self.body_parts)


class RequestProtocol:
    """Callback protocol for httptools.HttpRequestParser.

    All callbacks are guarded to be no-ops after a message is complete.
    This prevents pipelined requests from overwriting the first completed
    request when httptools processes multiple requests in a single buffer.
    """

    def __init__(self, max_body_kept: int | None = None) -> None:
        self.result = ParsedRequest()
        self._parser: HttpRequestParser | None = None
        self._max_body_kept = max_body_kept

    def _body_room(self) -> int | None:
        """Payload bytes still kept before the limit; ``None``: no limit."""
        if self._max_body_kept is None:
            return None
        return max(self._max_body_kept - self.result.body_size, 0)

    def set_parser(self, parser: HttpRequestParser) -> None:
        """Set the parser reference for accessing parsed metadata."""
        self._parser = parser

    def on_message_begin(self) -> None:
        """Called when a new message begins.

        Only resets if no message has been completed yet. This preserves
        the first request when pipelined requests arrive in the same buffer.
        """
        if not self.result.is_complete:
            self.result = ParsedRequest()

    def on_url(self, url: bytes) -> None:
        """Called when the URL is parsed.

        Note: May be called multiple times with URL chunks when data
        arrives incrementally. We accumulate all chunks.
        """
        if not self.result.is_complete:
            if self.result.url is None:
                self.result.url = url
            else:
                self.result.url += url

    def on_header(self, name: bytes, value: bytes) -> None:
        """Called for each header."""
        if not self.result.is_complete:
            self.result.headers.append((name, value))

    def on_headers_complete(self) -> None:
        """Called when all headers have been parsed."""
        if not self.result.is_complete and self._parser is not None:
            self.result.method = self._parser.get_method().decode(
                "ascii", errors="replace"
            )
            self.result.http_version = self._parser.get_http_version()
            self.result.headers_complete = True
            # The parser holds this protocol's bound callbacks, so the
            # reference back to it is a cycle that would keep the body
            # parts alive until the cyclic GC runs.  Nothing needs the
            # parser after the headers.
            self._parser = None

    def on_body(self, body: bytes) -> None:
        """Called for each chunk of body data."""
        self.keep_body(body)

    def keep_body(self, body: bytes) -> bytes:
        """Count *body* and keep the bytes within ``max_body_kept``.

        Returns the part kept: *body* itself when all of it fits, so a
        caller that attributes the same bytes elsewhere can keep the
        same object.
        """
        if self.result.is_complete:
            return b""
        room = self._body_room()
        self.result.body_size += len(body)
        if room is None or len(body) <= room:
            self.result.body_parts.append(body)
            return body
        kept = body[:room]
        if kept:
            self.result.body_parts.append(kept)
        return kept

    def on_message_complete(self) -> None:
        """Called when the message is fully parsed."""
        if not self.result.is_complete:
            self.result.is_complete = True


def _build_request_parser(
    max_body_kept: int | None = None,
) -> tuple[RequestProtocol, HttpRequestParser]:
    protocol = RequestProtocol(max_body_kept)
    parser = HttpRequestParser(protocol)
    protocol.set_parser(parser)
    return protocol, parser


class ParseStop(Enum):
    """Why a parse call returned."""

    COMPLETE = auto()
    """The requested parse stage finished; check ``parsed.is_complete``
    to learn whether the whole message reached its boundary."""

    EOF = auto()
    """The stream ended before the stage finished."""

    PARSE_ERROR = auto()
    """The bytes could not be parsed as HTTP."""

    READ_ERROR = auto()
    """Reading the stream raised; ``error`` carries the exception."""


@lazy_bytes_fields("wire_bytes")
@dataclass(frozen=True)
class ParseOutcome:
    """Result of a request parse call.

    ``parsed`` is ``None`` until the headers complete.  After that it
    is present for every stop kind, with the body parts consumed so
    far, so a caller can record a partial request.  ``wire_bytes`` is
    exact for every stop kind: everything attributed to this request,
    including framing, up to the point the parse stopped.
    """

    parsed: ParsedRequest | None
    wire_bytes: bytes
    stop: ParseStop
    error: Exception | None = None

    @property
    def complete_request(self) -> ParsedRequest | None:
        """The parsed request when the whole message reached its boundary."""
        if self.parsed is None or self.stop is not ParseStop.COMPLETE:
            return None
        if not self.parsed.is_complete:
            return None
        return self.parsed


class _ReadStatus(Enum):
    DATA = auto()
    EOF = auto()
    ERROR = auto()


def _chunk_limit_offset(scan: ChunkPayloadScan, budget: int) -> int | None:
    """Map a remaining payload budget to the wire offset to stop at.

    Returns the offset just past the last allowed payload byte and its
    framing. A partial chunk stops as soon as its payload reaches the
    budget. A budget spent exactly at a chunk boundary stops there as
    soon as the scan shows another chunk follows, even before any of
    that chunk's data arrives. Otherwise, ``None`` means the caller
    needs the message boundary or more data to decide.
    """
    has_partial = scan.partial is not None
    if budget == 0:
        return 0 if scan.payloads or has_partial else None

    for index, (start, end) in enumerate(scan.payloads):
        size = end - start
        if size > budget:
            return start + budget
        budget -= size
        if budget == 0:
            more = index + 1 < len(scan.payloads) or has_partial
            return end + 2 if more else None

    if scan.partial is not None:
        start, end = scan.partial
        if end - start >= budget:
            return start + budget
    return None


class _ChunkDelivery(NamedTuple):
    """What to deliver of an undelivered chunked buffer after a scan.

    The first ``length`` bytes are delivered, ``payload`` of them
    chunk data, stopping ``data_left`` data bytes before the end of a
    chunk, or at a chunk-size boundary when that is zero.  The parser
    is fed the first ``feed`` bytes, which can extend past ``length``.
    """

    length: int
    feed: int
    data_left: int
    payload: int


def _chunk_delivery(scan: ChunkPayloadScan, buffered: int) -> _ChunkDelivery:
    """Choose what to deliver of the ``buffered`` bytes ``scan`` covers."""
    payload = sum(end - start for start, end in scan.payloads)
    if scan.partial is None or not scan.data_left:
        return _ChunkDelivery(scan.resume_from, scan.resume_from, 0, payload)
    start, end = scan.partial
    if end > start:
        # Inside a chunk's data, every buffered byte belongs to the
        # body, so all of them are delivered now.
        return _ChunkDelivery(
            buffered, buffered, scan.data_left, payload + end - start
        )
    # A size line waits for its chunk's first data byte, so the limit
    # cuts it from the wire however reads split.  The parser still
    # checks it now, so a bad one is reported even if no data follows.
    return _ChunkDelivery(scan.resume_from, buffered, 0, payload)


class _ByteParts:
    """Append-only bytes kept as the pieces they arrived in.

    A ``bytes`` piece is retained by reference, so attributing a large
    body read to a request costs a list entry instead of a copy.  The
    pieces are joined only when the whole is asked for.
    """

    def __init__(self) -> None:
        self.parts: list[bytes] = []
        self._size = 0

    def extend(self, data: bytes | bytearray | memoryview) -> None:
        if data:
            self.parts.append(bytes(data))
            self._size += len(data)

    def __len__(self) -> int:
        return self._size

    def __bytes__(self) -> bytes:
        return b"".join(self.parts)


class AsyncRequestParser:
    """Async wrapper for httptools.HttpRequestParser with wire tracking.

    This class combines asyncio stream reading with httptools parsing while
    preserving the exact bytes received on the wire. It correctly handles
    pipelined requests by returning bytes read past the end of the
    current request to the stream via ``localstub.http.stream``, where
    any later consumer of the reader picks them up in order.
    """

    def __init__(
        self,
        max_read: int = 8192,
        *,
        max_body_kept: int | None = None,
    ) -> None:
        """``max_read`` is the most bytes requested from the stream in
        one read.  ``max_body_kept`` limits the payload bytes kept in the
        parsed body and the attributed wire bytes; the rest of the body is
        still read, counted in ``ParsedRequest.body_size`` and passed to
        the connection sink, then dropped.
        """
        self._protocol, self._parser = _build_request_parser(max_body_kept)
        self._wire = _ByteParts()
        # Payload bytes a chunked wire may still keep, tracked apart
        # from the protocol's count so a parse error cannot skew the cut.
        self._wire_room = max_body_kept
        # Set once the body limit cut the wire; later bytes are dropped.
        self._wire_cut = False
        # Data bytes still to come of the chunk the delivered bytes stop
        # inside; zero when they stop at a chunk-size boundary.
        self._chunk_data_left = 0
        # Leading undelivered chunked bytes already fed: a size line
        # whose data has not arrived yet.
        self._chunk_fed = 0
        self._head_size = 0
        # Pieces of ``_wire`` already passed to the connection sink.
        self._connection_wire_synced = 0
        self._max_read = max_read
        self._upgraded = False
        self._read_error: Exception | None = None
        self._header_error: Exception | None = None

    async def parse(
        self,
        reader: ByteStream,
        connection_wire: WireSink | None = None,
    ) -> ParseOutcome:
        """Parse a complete HTTP request from the stream.

        Args:
            reader: The stream to read from.
            connection_wire: Optional buffer to accumulate connection-level
                bytes (for tracking across multiple requests).

        Returns:
            The parse outcome; ``complete_request`` is the request when
            it reached its message boundary.

        Note:
            This method parses headers and bodies in buffered segments while
            preserving exact wire bytes. Any bytes belonging to subsequent
            pipelined requests are returned to the stream with
            ``localstub.http.stream.unread_data()`` for the next consumer
            of the reader.
        """
        outcome, remaining = await self.parse_headers(
            reader,
            connection_wire,
        )
        parsed = outcome.parsed
        if parsed is None or outcome.stop is not ParseStop.COMPLETE:
            return outcome

        if parsed.is_complete:
            stream.unread_data(reader, remaining)
            return outcome

        return await self.continue_parse_body(
            reader,
            remaining,
            connection_wire,
        )

    @property
    def wire_bytes(self) -> bytes:
        """Return the accumulated wire bytes."""
        return bytes(self._wire)

    async def parse_headers(
        self,
        reader: ByteStream,
        connection_wire: WireSink | None = None,
        *,
        initial_data: bytes = b"",
    ) -> tuple[ParseOutcome, bytearray]:
        """Parse request headers only, stopping before body.

        Args:
            reader: The stream to read from.
            connection_wire: Optional buffer to accumulate connection-level
                bytes (for tracking across multiple requests).
            initial_data: Bytes already read from this stream, before any
                bytes still buffered in reader.

        Returns:
            Tuple of (outcome, remaining_buffer).  The outcome's
            ``parsed`` is present once the headers are complete, and
            ``remaining_buffer`` holds bytes read but not yet processed,
            which should be passed to continue_parse_body().  On any
            other stop the remaining buffer is empty.  A ``PARSE_ERROR``
            stop can carry ``parsed``: the parser rejects some requests
            at the header boundary, after the headers completed, such
            as a ``Transfer-Encoding`` whose final coding is not
            ``chunked`` (RFC 9112 §6.1).  Check ``stop`` before reading
            the body.
        """
        buffer = bytearray(initial_data)
        fed = 0
        status = _ReadStatus.DATA

        while not self._protocol.result.headers_complete:
            header_end = buffer.find(HEADER_TERMINATOR)
            if header_end == -1 and fed == len(buffer):
                status = await self._read_more(reader, buffer)
                if status is not _ReadStatus.DATA:
                    break
                header_end = buffer.find(HEADER_TERMINATOR)

            feed_end = (
                header_end + len(HEADER_TERMINATOR)
                if header_end != -1
                else len(buffer)
            )
            if feed_end == fed:
                break

            segment = bytes(buffer[fed:feed_end])
            try:
                self._parser.feed_data(segment)
            except HttpParserUpgrade:
                self._note_upgrade()
            except HttpParserError as exc:
                self._header_error = exc
                error_offset = self._precise_error_offset(
                    bytes(buffer[:feed_end])
                )
                self._wire.extend(buffer[:error_offset])
                self._sync_connection_wire(connection_wire)
                stream.unread_data(reader, buffer[error_offset:])
                return self._outcome(ParseStop.PARSE_ERROR, exc), bytearray()

            fed = feed_end

        if not self._protocol.result.headers_complete:
            self._wire.extend(buffer)
            self._sync_connection_wire(connection_wire)
            return self._headers_stopped(status), bytearray()

        header_end = buffer.find(HEADER_TERMINATOR) + len(HEADER_TERMINATOR)
        self._wire.extend(buffer[:header_end])
        self._head_size = len(self._wire)
        self._sync_connection_wire(connection_wire)
        return self._outcome(ParseStop.COMPLETE), buffer[header_end:]

    async def continue_parse_body(
        self,
        reader: ByteStream,
        remaining_buffer: bytearray,
        connection_wire: WireSink | None = None,
        *,
        max_body_bytes: int | None = None,
    ) -> ParseOutcome:
        """Continue parsing the request body after headers.

        Call this after parse_headers() and after sending any interim
        response (like 100 Continue).

        Args:
            reader: The stream to continue reading from.
            remaining_buffer: Buffer returned from parse_headers().
            connection_wire: Optional buffer for connection-level tracking.
            max_body_bytes: Stop after consuming this many payload bytes,
                excluding transfer framing, or at the message boundary,
                whichever comes first.  ``None`` reads to the boundary.

        Returns:
            The parse outcome.  Its ``wire_bytes`` covers the whole
            request read so far; bytes beyond the stopping point are
            returned to the stream.
        """
        buffer = remaining_buffer
        result = self._protocol.result

        if result.is_complete or max_body_bytes == 0:
            stream.unread_data(reader, buffer)
            self._sync_connection_wire(connection_wire)
            return self._outcome(ParseStop.COMPLETE)

        if is_chunked_transfer(result.headers):
            return await self._parse_chunked_body(
                reader,
                buffer,
                connection_wire,
                max_body_bytes,
            )

        body_length = content_length(result.headers)
        if body_length is None:
            return self._unframed_body(reader, buffer, connection_wire)
        return await self._parse_content_length_body(
            reader,
            buffer,
            body_length,
            connection_wire,
            max_body_bytes,
        )

    def _unframed_body(
        self,
        reader: ByteStream,
        buffer: bytearray,
        connection_wire: WireSink | None,
    ) -> ParseOutcome:
        """Refuse to read a body whose length the headers do not give.

        httptools leaves a request open past its headers only when
        they framed a body, so reaching here means it rejected the
        request at the header boundary and ``parse_headers()`` already
        reported that.  The stage stays a parse error rather than
        reading an undelimited body; the buffered bytes go back to the
        stream.
        """
        stream.unread_data(reader, buffer)
        self._sync_connection_wire(connection_wire)
        return self._outcome(ParseStop.PARSE_ERROR, self._header_error)

    def snapshot(self) -> ParseOutcome:
        """Describe what has been parsed so far without reading further.

        For a parse call that was cancelled: the outcome carries the
        headers and the body parts received before the interruption,
        as a ``COMPLETE`` stop whose message is incomplete, the same
        shape as a stage the caller limited on purpose.
        """
        return self._outcome(ParseStop.COMPLETE)

    def _outcome(
        self,
        stop: ParseStop,
        error: Exception | None = None,
    ) -> ParseOutcome:
        result = self._protocol.result
        parsed = result if result.headers_complete else None
        outcome = ParseOutcome(parsed, b"", stop, error)
        set_lazy_bytes(outcome, "wire_bytes", LazyBytes(self._wire.parts))
        return outcome

    def _headers_stopped(self, status: _ReadStatus) -> ParseOutcome:
        """Outcome for a header read that ended before they completed.

        With data still flowing the loop only stops when the parser
        refused to complete the headers, which is a parse failure.
        """
        if status is _ReadStatus.DATA:
            return self._outcome(ParseStop.PARSE_ERROR)
        return self._body_outcome(status)

    def _body_outcome(self, status: _ReadStatus) -> ParseOutcome:
        """Outcome for a body read; the stage completed unless the
        stream ended or failed first."""
        if status is _ReadStatus.ERROR:
            return self._outcome(ParseStop.READ_ERROR, self._read_error)
        if status is _ReadStatus.EOF:
            return self._outcome(ParseStop.EOF)
        return self._outcome(ParseStop.COMPLETE)

    async def _read_more(
        self,
        reader: ByteStream,
        buffer: bytearray,
    ) -> _ReadStatus:
        try:
            data = await stream.read(reader, self._max_read)
        except Exception as exc:
            LOG.debug("Failed to read request data", exc_info=True)
            self._read_error = exc
            return _ReadStatus.ERROR

        if not data:
            return _ReadStatus.EOF

        buffer.extend(data)
        return _ReadStatus.DATA

    def _sync_connection_wire(
        self,
        connection_wire: WireSink | None,
    ) -> None:
        if connection_wire is None:
            return

        parts = self._wire.parts
        for part in parts[self._connection_wire_synced :]:
            connection_wire.extend(part)
        self._connection_wire_synced = len(parts)

    def _precise_error_offset(
        self,
        data: bytes,
        *,
        accepted: bytes = b"",
    ) -> int:
        """Count the bytes of *data* up to the one that stops the parse.

        A fresh parser takes *data* one byte at a time, which is the
        only way to learn which byte it rejects, or which one completes
        a message.  *accepted* is what the request's own parser took
        before *data*.  It is replayed in one call to put the fresh
        parser in the same state, so the byte-at-a-time scan covers
        *data* alone however large the body before it.  ``0`` means
        the parser rejected *accepted* itself.
        """
        # Nothing reads this parser's body, so none of it is kept.
        protocol, parser = _build_request_parser(max_body_kept=0)
        index = 0
        try:
            if accepted:
                parser.feed_data(accepted)
            for index, value in enumerate(data, start=1):
                parser.feed_data(bytes((value,)))
                if protocol.result.is_complete:
                    return index
        except HttpParserError:
            return index
        return len(data)

    def _body_parse_error(
        self,
        reader: ByteStream,
        buffer: bytearray,
        consumed_guess: int,
        connection_wire: WireSink | None,
        error: Exception,
    ) -> ParseOutcome:
        replay = bytes(self._wire)
        if self._wire_cut:
            # The kept wire stops short of the bytes already fed.  The
            # failing segment starts at a chunk-size boundary, or inside
            # a chunk with known data left, so the head, plus a size
            # line for that data, puts a fresh parser in the same state.
            replay = replay[: self._head_size]
            if self._chunk_data_left:
                replay += b"%x\r\n" % self._chunk_data_left
        body_offset = self._precise_error_offset(
            bytes(buffer[:consumed_guess]), accepted=replay
        )
        keep = self._chunk_wire_keep(buffer, body_offset)
        self._extend_wire(buffer[:body_offset], keep, connection_wire)
        self._sync_connection_wire(connection_wire)
        stream.unread_data(reader, buffer[body_offset:])
        return self._outcome(ParseStop.PARSE_ERROR, error)

    def _note_upgrade(self) -> None:
        """Arrange for an Upgrade request's declared body to be read.

        httptools stops at the header boundary of an Upgrade request
        and marks the message complete without parsing any declared
        body (RFC 9110 allows Upgrade requests to carry one).  Clear
        the premature completion flag so the body framing logic runs;
        the body is then consumed without the parser, which accepts
        no further data after the upgrade.  CONNECT requests have no
        content, so their tunnel bytes are never mistaken for a body,
        and ``Content-Length: 0`` declares none, so the header boundary
        stays the message boundary.
        """
        self._upgraded = True
        result = self._protocol.result
        if result.method == "CONNECT":
            return
        declared = content_length(result.headers)
        if is_chunked_transfer(result.headers) or (
            declared is not None and declared > 0
        ):
            result.is_complete = False

    def _deliver_upgrade_body(
        self,
        parts: list[bytes],
        *,
        complete: bool,
    ) -> None:
        """Record an Upgrade request's body via the protocol callbacks.

        The httptools parser refuses data after an upgrade, so the
        callbacks it would have made for the body are made directly.
        """
        for part in parts:
            self._protocol.on_body(part)
        if complete:
            self._protocol.on_message_complete()

    async def _parse_content_length_body(
        self,
        reader: ByteStream,
        buffer: bytearray,
        content_length: int,
        connection_wire: WireSink | None,
        max_body_bytes: int | None,
    ) -> ParseOutcome:
        target = (
            content_length
            if max_body_bytes is None
            else min(max_body_bytes, content_length)
        )
        # The length alone delimits the body, so its bytes bypass
        # httptools and go straight to the protocol callbacks, the same
        # way an Upgrade request's body does.  Each piece is delivered
        # and attributed as the same object, without copies.
        consumed = min(len(buffer), target)
        if consumed:
            self._deliver_length_body(
                bytes(buffer[:consumed]), connection_wire
            )
            del buffer[:consumed]
            self._sync_connection_wire(connection_wire)
        status = _ReadStatus.DATA
        while consumed < target:
            # Never read past the message boundary: the next bytes
            # belong to whoever reads the stream after this request.
            read_size = min(self._max_read, target - consumed)
            try:
                data = await stream.read(reader, read_size)
            except Exception as exc:
                LOG.debug("Failed to read request data", exc_info=True)
                self._read_error = exc
                status = _ReadStatus.ERROR
                break
            if not data:
                status = _ReadStatus.EOF
                break
            if len(data) > read_size:
                # A ByteStream may hand back more than was asked for.
                stream.unread_data(reader, data[read_size:])
                data = data[:read_size]
            self._deliver_length_body(data, connection_wire)
            consumed += len(data)
            self._sync_connection_wire(connection_wire)

        if consumed == content_length:
            self._protocol.on_message_complete()
        stream.unread_data(reader, buffer)
        self._sync_connection_wire(connection_wire)
        return self._body_outcome(status)

    def _deliver_length_body(
        self,
        data: bytes,
        connection_wire: WireSink | None,
    ) -> None:
        # The wire keeps the very object the body keeps, even when the
        # limit cuts this piece, so the recording can share the two.
        kept = self._protocol.keep_body(data)
        if len(kept) == len(data):
            self._wire.extend(data)
        else:
            self._cut_wire(data, kept, connection_wire)

    def _extend_wire(
        self,
        data: bytes | bytearray | memoryview,
        keep: int | None,
        connection_wire: WireSink | None,
    ) -> None:
        """Attribute *data* to the request, keeping its first *keep* bytes.

        ``keep`` of ``None`` keeps all of it.
        """
        if self._wire_cut:
            keep = 0
        if keep is None or keep >= len(data):
            self._wire.extend(data)
            return
        self._cut_wire(data, data[:keep], connection_wire)

    def _cut_wire(
        self,
        data: bytes | bytearray | memoryview,
        kept: bytes | bytearray | memoryview,
        connection_wire: WireSink | None,
    ) -> None:
        """Keep *kept*, a prefix of *data*, and no wire bytes after it.

        Bytes the body limit cut are not kept, but the connection sink
        still receives them.
        """
        self._wire.extend(kept)
        self._wire_cut = True
        self._sync_connection_wire(connection_wire)
        if connection_wire is not None:
            connection_wire.extend(data[len(kept) :] if kept else data)

    def _chunk_wire_keep(
        self,
        buffer: bytearray,
        end: int,
        *,
        delivered: int | None = None,
    ) -> int | None:
        """Wire bytes of chunked ``buffer[:end]`` within the body limit.

        ``None`` keeps them all, framing and trailers included, unless
        a payload byte in them is past the limit.  ``delivered`` is the
        payload the body received from them, when the parser stopped
        before payload that the scan finds.
        """
        room = self._wire_room
        if room is None or self._wire_cut:
            return None
        scan = scan_chunk_payloads(
            buffer[:end], data_left=self._chunk_data_left
        )
        if delivered is None:
            spans = (
                scan.payloads
                if scan.partial is None
                else (
                    *scan.payloads,
                    scan.partial,
                )
            )
            delivered = sum(stop - start for start, stop in spans)
        if delivered <= room:
            self._wire_room = room - delivered
            return None
        return _chunk_limit_offset(scan, room)

    def _feed_chunks(
        self,
        buffer: bytearray,
        delivery: _ChunkDelivery,
        connection_wire: WireSink | None,
    ) -> None:
        """Deliver the chunked bytes in ``buffer[:delivery.length]``.

        The bytes are removed from the buffer once the parser accepted
        them; when the parser raises they stay so the error offset can
        be located.  The parser is fed up to ``delivery.feed``, which
        includes a size line still waiting for its data, but never
        the same bytes twice.  After an upgrade the parser cannot be
        fed, so the chunk framing is stripped and the payloads
        delivered directly.
        """
        # Views rather than copies: httptools copies what it delivers
        # and the wire copies only what it keeps.
        length = delivery.length
        if self._upgraded:
            self._deliver_upgrade_body(
                _chunk_payload_parts(buffer[:length], self._chunk_data_left),
                complete=False,
            )
        else:
            with memoryview(buffer)[self._chunk_fed : delivery.feed] as data:
                self._parser.feed_data(data)
        # Only once the bytes are accepted: a rejected segment is
        # attributed, and charged to the limit, by the error path.
        keep = self._chunk_wire_keep(buffer, length)
        with memoryview(buffer)[:length] as segment:
            self._extend_wire(segment, keep, connection_wire)
        del buffer[:length]
        self._chunk_data_left = delivery.data_left
        self._chunk_fed = delivery.feed - length

    async def _parse_chunked_body(
        self,
        reader: ByteStream,
        buffer: bytearray,
        connection_wire: WireSink | None,
        max_body_bytes: int | None,
    ) -> ParseOutcome:
        """Consume chunk framing, delivering chunk data as it arrives.

        ``buffer`` only ever holds bytes not yet delivered, so every
        scan starts at offset zero, at a chunk-size boundary or
        ``_chunk_data_left`` bytes before the end of a chunk's data.
        The parser has seen none of them except the first
        ``_chunk_fed``: a size line it checked while its data has not
        arrived.  A cancelled parse delivers the buffer as the end of
        the stream does, so everything received stays recorded.  A
        chunk's data is delivered without waiting for the chunk to
        end, so a large chunk never accumulates in the buffer.
        """
        counted = 0
        while True:
            try:
                scan = scan_chunk_payloads(
                    buffer, data_left=self._chunk_data_left
                )
            except ChunkScanError as exc:
                return self._chunk_scan_error(
                    reader,
                    buffer,
                    exc,
                    connection_wire,
                    budget=(
                        None
                        if max_body_bytes is None
                        else max_body_bytes - counted
                    ),
                )

            if max_body_bytes is not None:
                stop_at = _chunk_limit_offset(scan, max_body_bytes - counted)
                if stop_at is not None:
                    return self._finish_chunked_prefix(
                        reader,
                        buffer,
                        stop_at,
                        connection_wire,
                        _ReadStatus.DATA,
                        complete=False,
                    )

            if scan.end is not None:
                return self._finish_chunked_prefix(
                    reader,
                    buffer,
                    scan.end,
                    connection_wire,
                    _ReadStatus.DATA,
                    complete=True,
                )

            delivery = _chunk_delivery(scan, len(buffer))
            counted += delivery.payload
            if delivery.feed:
                try:
                    self._feed_chunks(buffer, delivery, connection_wire)
                except HttpParserError as exc:
                    return self._body_parse_error(
                        reader,
                        buffer,
                        delivery.feed,
                        connection_wire,
                        exc,
                    )
                self._sync_connection_wire(connection_wire)
            status = await self._read_more_chunked(
                reader, buffer, connection_wire
            )
            if status is not _ReadStatus.DATA:
                return self._finish_chunked_prefix(
                    reader,
                    buffer,
                    len(buffer),
                    connection_wire,
                    status,
                    complete=False,
                )

    async def _read_more_chunked(
        self,
        reader: ByteStream,
        buffer: bytearray,
        connection_wire: WireSink | None,
    ) -> _ReadStatus:
        """Read more of a chunked body, keeping what arrived if cancelled.

        Only the snapshot reports a cancelled parse, so the buffer is
        delivered as the end of the stream would deliver it, and that
        outcome is dropped.
        """
        try:
            return await self._read_more(reader, buffer)
        except asyncio.CancelledError:
            self._finish_chunked_prefix(
                reader,
                buffer,
                len(buffer),
                connection_wire,
                _ReadStatus.EOF,
                complete=False,
            )
            raise

    def _chunk_scan_error(
        self,
        reader: ByteStream,
        buffer: bytearray,
        error: ChunkScanError,
        connection_wire: WireSink | None,
        *,
        budget: int | None,
    ) -> ParseOutcome:
        """Attribute the bytes up to a bad chunk-framing byte to the request.

        The payload before the bad byte is still delivered, to the
        parser or, after an upgrade, through the upgrade-body callbacks,
        so the recorded body reflects what was consumed before the
        error however the reads were split.
        """
        if budget is not None:
            # The scanner may have reached an error beyond the payload
            # limit. Rescan only the valid prefix before attributing it.
            scan = scan_chunk_payloads(
                buffer[: error.offset - 1], data_left=self._chunk_data_left
            )
            stop_at = _chunk_limit_offset(scan, budget)
            if (
                stop_at is None
                and sum(end - start for start, end in scan.payloads) == budget
            ):
                stop_at = scan.resume_from
            if stop_at is not None:
                return self._finish_chunked_prefix(
                    reader,
                    buffer,
                    stop_at,
                    connection_wire,
                    _ReadStatus.DATA,
                    complete=False,
                )

        prefix = bytes(buffer[: error.offset])
        received = self._protocol.result.body_size
        if self._upgraded:
            self._deliver_upgrade_body(
                _chunk_payload_parts(
                    buffer[: error.offset - 1], self._chunk_data_left
                ),
                complete=False,
            )
        else:
            try:
                self._parser.feed_data(prefix[self._chunk_fed :])
            except HttpParserError:
                LOG.debug("Parser rejected chunk prefix", exc_info=True)
        # The bad byte itself would fail the scan, so map the limit
        # over the valid prefix only.  httptools can reject framing the
        # scanner accepted, such as a chunk extension, and then never
        # delivers the payload the scan finds after it, so only what
        # the body received counts against the limit.
        keep = self._chunk_wire_keep(
            buffer,
            error.offset - 1,
            delivered=self._protocol.result.body_size - received,
        )
        self._extend_wire(prefix, keep, connection_wire)
        self._sync_connection_wire(connection_wire)
        stream.unread_data(reader, buffer[error.offset :])
        return self._outcome(ParseStop.PARSE_ERROR, error)

    def _finish_chunked_prefix(
        self,
        reader: ByteStream,
        buffer: bytearray,
        offset: int,
        connection_wire: WireSink | None,
        status: _ReadStatus,
        *,
        complete: bool,
    ) -> ParseOutcome:
        """Consume the undelivered chunked bytes up to ``offset``.

        ``offset`` is the message boundary when the terminal chunk was
        reached, the threshold stop inside the body, or the end of the
        buffer when the stream ended first.
        """
        with memoryview(buffer)[:offset] as segment:
            if self._upgraded:
                self._deliver_upgrade_body(
                    _chunk_payload_parts(
                        buffer[:offset], self._chunk_data_left
                    ),
                    complete=complete,
                )
            else:
                try:
                    with segment[self._chunk_fed :] as unfed:
                        self._parser.feed_data(unfed)
                except HttpParserError as exc:
                    return self._body_parse_error(
                        reader, buffer, offset, connection_wire, exc
                    )
            keep = self._chunk_wire_keep(buffer, offset)
            self._extend_wire(segment, keep, connection_wire)

        stream.unread_data(reader, buffer[offset:])
        self._sync_connection_wire(connection_wire)
        return self._body_outcome(status)


def _chunk_payload_parts(buffer: bytearray, data_left: int) -> list[bytes]:
    """Extract chunk payloads, including a trailing partial chunk.

    ``data_left`` is passed to the scan, for a buffer that starts
    inside a chunk's data.  A partial chunk whose data has not started
    yet contributes no part, so a bare size line never records an
    empty body part.
    """
    scan = scan_chunk_payloads(buffer, data_left=data_left)
    parts = [bytes(buffer[start:end]) for start, end in scan.payloads]
    if scan.partial is not None:
        start, end = scan.partial
        if end > start:
            parts.append(bytes(buffer[start:end]))
    return parts


class HTTPRequestReader:
    """Public interface for reading HTTP requests from streams.

    This provides a clean way to parse HTTP requests without needing
    an AsyncHTTPTestServer instance.
    """

    def __init__(self, max_read: int = 8192) -> None:
        self._max_read = max_read

    async def read_request(
        self,
        reader: ByteStream,
        writer: Writer | None = None,
        connection_wire: WireSink | None = None,
    ) -> RecordedHTTPRequest | None:
        """Parse a complete HTTP request from the stream.

        Args:
            reader: The stream to read from
            writer: Optional writer to extract client info from
            connection_wire: Optional buffer for connection-level tracking

        Returns:
            RecordedHTTPRequest or None on EOF/parse error, or when the
            request did not reach its message boundary
        """
        parser = AsyncRequestParser(max_read=self._max_read)
        outcome = await parser.parse(reader, connection_wire)

        parsed = outcome.complete_request
        if parsed is None:
            return None

        return RecordedHTTPRequest.from_parsed(
            parsed, outcome.wire_bytes, writer=writer
        )
