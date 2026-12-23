from __future__ import annotations

import re
from dataclasses import dataclass

HEADER_TERMINATOR = b"\r\n\r\n"
CRLF = b"\r\n"


class ChunkScanError(Exception):
    def __init__(self, offset: int) -> None:
        self.offset = offset


@dataclass(frozen=True)
class ChunkScanResult:
    end: int | None
    resume_from: int


@dataclass(frozen=True)
class ChunkPayloadScan:
    """Chunk payload locations found by scanning chunk framing.

    ``payloads`` holds the ``(start, end)`` data ranges of the complete
    chunks after the scan start, in wire order.  ``partial`` is the
    data range buffered so far for the first incomplete chunk, once
    its size line is complete; the range is empty until any of its
    data arrives.  ``end`` is the offset past the chunked body once
    the terminal chunk and any trailers are complete.  ``resume_from``
    is the chunk-size boundary of the first incomplete chunk, so a
    caller can rescan from there after appending data; it is the scan
    start instead when that chunk is the one the scan resumed inside.
    ``data_left`` is how many data bytes that chunk still lacks once
    its size line is complete, and ``0`` otherwise.  A caller that
    consumes the buffer up to the end of a ``partial`` with data left
    passes ``data_left`` to the scan of the bytes that follow.
    """

    payloads: tuple[tuple[int, int], ...]
    partial: tuple[int, int] | None
    end: int | None
    resume_from: int
    data_left: int = 0


def content_length(headers: list[tuple[bytes, bytes]]) -> int | None:
    for name, value in reversed(headers):
        if name.lower() != b"content-length":
            continue
        # RFC 9110: Content-Length is 1*DIGIT.  int() alone is too
        # lenient (accepts sign prefixes and underscores).
        digits = value.strip()
        if not digits.isdigit():
            return None
        # Leading zeros are valid digits that leave the value unchanged
        # but count toward the interpreter's conversion limit.
        digits = digits.lstrip(b"0") or b"0"
        try:
            return int(digits)
        except ValueError:
            # int() refuses digit strings longer than the
            # interpreter's conversion limit
            # (sys.get_int_max_str_digits(), 4300 by default).
            return None
    return None


def is_chunked_transfer(headers: list[tuple[bytes, bytes]]) -> bool:
    for name, value in headers:
        if name.lower() != b"transfer-encoding":
            continue
        for token in value.split(b","):
            if token.strip().lower() == b"chunked":
                return True
    return False


def response_has_body(method: str | None, status: int) -> bool:
    """Whether a response to ``method`` with ``status`` carries a body.

    A response to HEAD and any 1xx, 204, or 304 response has no body
    on the wire whatever its headers say (RFC 9112 §6.3); writing one
    would be read as the start of the next response.
    """
    if method is not None and method.upper() == "HEAD":
        return False
    return not (100 <= status < 200 or status in {204, 304})


_HEX_DIGITS = re.compile(rb"[0-9A-Fa-f]*")


def _parse_chunk_size(
    buffer: bytearray,
    start: int,
    end: int,
) -> int:
    if start == end:
        raise ChunkScanError(start + 1)
    return int(bytes(buffer[start:end]), 16)


def _scan_chunk_size_line(
    buffer: bytearray,
    start: int,
) -> tuple[int, int] | None:
    # One match finds the digits rather than a Python loop per byte.
    digits = _HEX_DIGITS.match(buffer, start)
    assert digits is not None  # "*" also matches no digits
    size_end = digits.end()
    if size_end >= len(buffer):
        return None

    current = buffer[size_end]
    if current == ord(";"):
        line_end = buffer.find(CRLF, size_end)
        if line_end == -1:
            return None
        return _parse_chunk_size(buffer, start, size_end), line_end + 2

    if current == ord("\r"):
        if size_end + 1 >= len(buffer):
            return None
        if buffer[size_end + 1] != ord("\n"):
            raise ChunkScanError(size_end + 1)
        return _parse_chunk_size(buffer, start, size_end), size_end + 2

    raise ChunkScanError(size_end + 1)


def scan_chunked_body(
    buffer: bytearray,
    start: int = 0,
) -> ChunkScanResult:
    """Scan chunk framing from a known chunk-size boundary.

    `resume_from` identifies the first incomplete chunk so callers can
    continue scanning after appending data without revisiting complete chunks.
    """
    scan = scan_chunk_payloads(buffer, start)
    return ChunkScanResult(end=scan.end, resume_from=scan.resume_from)


def _terminal_chunk_end(buffer: bytearray, data_start: int) -> int | None:
    """Return the offset past the chunked body once its end is complete."""
    if buffer.startswith(CRLF, data_start):
        return data_start + 2
    trailer_end = buffer.find(HEADER_TERMINATOR, data_start)
    if trailer_end == -1:
        return None
    return trailer_end + len(HEADER_TERMINATOR)


def _check_chunk_terminator(buffer: bytearray, data_end: int) -> None:
    """Raise ChunkScanError at the first byte that is not the chunk CRLF."""
    for offset, expected in enumerate(CRLF, start=data_end):
        if buffer[offset] != expected:
            raise ChunkScanError(offset + 1)


def scan_chunk_payloads(
    buffer: bytearray,
    start: int = 0,
    *,
    data_left: int = 0,
) -> ChunkPayloadScan:
    """Locate chunk payloads from a known chunk-size boundary.

    Complete chunks are reported with their data ranges so a caller
    can map a payload byte count to a wire offset; the first
    incomplete chunk is reported as ``partial`` once its size line is
    complete.  A positive ``data_left`` starts the scan inside a chunk
    whose size line came earlier: that many of its data bytes, then
    its CRLF, come first.  Raises ChunkScanError on a malformed
    chunk-size line or a bad chunk-data terminator.
    """
    payloads: list[tuple[int, int]] = []
    index = start
    chunk = (
        (data_left, start)
        if data_left
        else _scan_chunk_size_line(buffer, start)
    )

    while chunk is not None:
        chunk_size, data_start = chunk

        if chunk_size == 0:
            end = _terminal_chunk_end(buffer, data_start)
            resume_from = index if end is None else end
            return ChunkPayloadScan(tuple(payloads), None, end, resume_from)

        data_end = data_start + chunk_size
        if data_end + 2 > len(buffer):
            partial = (data_start, min(data_end, len(buffer)))
            return ChunkPayloadScan(
                tuple(payloads),
                partial,
                None,
                index,
                data_left=max(data_end - len(buffer), 0),
            )
        _check_chunk_terminator(buffer, data_end)

        payloads.append((data_start, data_end))
        index = data_end + 2
        chunk = _scan_chunk_size_line(buffer, index)

    return ChunkPayloadScan(tuple(payloads), None, None, index)
