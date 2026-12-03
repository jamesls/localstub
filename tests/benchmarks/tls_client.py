"""Client process for the TLS intercept proxy benchmark.

Usage: tls_client.py PROXY_HOST PROXY_PORT CA_FILE

Opens a CONNECT tunnel through the proxy, completes the TLS handshake,
and writes ``connected`` to stdout.  Then, for each count read from
stdin, it sends that many S3 PutObject requests with
``Expect: 100-continue`` over the keep-alive connection, one at a time,
and writes the status line of the last response to stdout.
"""

from __future__ import annotations

import socket
import ssl
import sys

HOST = "bench-bucket.s3.us-west-2.amazonaws.com"
PUT_BODY = b"b" * 1024
PUT_HEAD = (
    b"PUT /bench-bucket/key HTTP/1.1\r\n"
    b"Host: " + HOST.encode() + b"\r\n"
    b"Content-Type: application/octet-stream\r\n"
    b"Content-Length: %d\r\n"
    b"Expect: 100-continue\r\n"
    b"\r\n" % len(PUT_BODY)
)


class Connection:
    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self._buffer = bytearray()

    def send(self, data: bytes) -> None:
        self._sock.sendall(data)

    def read_head(self) -> bytes:
        while (end := self._buffer.find(b"\r\n\r\n")) < 0:
            self._fill()
        head = bytes(self._buffer[: end + 4])
        del self._buffer[: end + 4]
        return head

    def read_exactly(self, size: int) -> bytes:
        while len(self._buffer) < size:
            self._fill()
        data = bytes(self._buffer[:size])
        del self._buffer[:size]
        return data

    def _fill(self) -> None:
        data = self._sock.recv(65536)
        if not data:
            raise ConnectionError("the proxy closed the connection")
        self._buffer += data


def connect(proxy_host: str, proxy_port: int, ca_file: str) -> Connection:
    sock = socket.create_connection((proxy_host, proxy_port))
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    tunnel = Connection(sock)
    target = b"%s:443" % HOST.encode()
    tunnel.send(b"CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n" % (target, target))
    reply = tunnel.read_head()
    if not reply.startswith(b"HTTP/1.1 200 "):
        raise ConnectionError(f"CONNECT failed: {reply!r}")
    context = ssl.create_default_context(cafile=ca_file)
    return Connection(context.wrap_socket(sock, server_hostname=HOST))


def content_length(head: bytes) -> int:
    for line in head.split(b"\r\n")[1:]:
        name, _, value = line.partition(b":")
        if name.lower() == b"content-length":
            return int(value)
    return 0


def put_objects(connection: Connection, count: int) -> bytes:
    status_line = b""
    for _ in range(count):
        connection.send(PUT_HEAD)
        interim = connection.read_head()
        if not interim.startswith(b"HTTP/1.1 100 "):
            raise ConnectionError(f"expected 100 Continue: {interim!r}")
        connection.send(PUT_BODY)
        head = connection.read_head()
        connection.read_exactly(content_length(head))
        status_line = head.split(b"\r\n", 1)[0]
    return status_line


def main() -> None:
    connection = connect(sys.argv[1], int(sys.argv[2]), sys.argv[3])
    sys.stdout.buffer.write(b"connected\n")
    sys.stdout.buffer.flush()
    for line in sys.stdin.buffer:
        sys.stdout.buffer.write(put_objects(connection, int(line)) + b"\n")
        sys.stdout.buffer.flush()


if __name__ == "__main__":
    main()
