#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A request whose body length is ambiguous (RFC 9112, section 6) must be rejected and its connection closed.
# Otherwise a proxy in front of the server can frame it differently, and the bytes after the body as the
# server sees it are served as the next request on the same connection.
#
# Each case sends one request, reads one response, then sends a second request on the same socket, the way
# a proxy reuses a backend connection. A raw socket is used because curl rewrites the framing headers.

python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_HTTP}" <<'EOF'
import re
import socket
import sys

host, port = sys.argv[1], int(sys.argv[2])

SECOND = b'GET /?query=SELECT+42424242 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n'
P = b'POST /?query=SELECT+40000 HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n'
GET = b'GET /?query=SELECT+40000 HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n'
P10 = b'POST /?query=SELECT+40000 HTTP/1.0\r\nHost: localhost\r\n'
MULTIPART = b'--XB\r\nContent-Disposition: form-data; name="param_p"\r\nX-Note: a\r\n b\r\n\r\n1\r\n--XB--\r\n'

# The query gets the body appended after a line break, so the body `+1` makes it return 40001.
CASES = [
    ('te-and-cl', P + b'Transfer-Encoding: chunked\r\nContent-Length: 5\r\n\r\n0\r\n\r\n'),
    ('cl-and-te', P + b'Content-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n'),
    ('two-cl-short-first', P + b'Content-Length: 0\r\nContent-Length: 2\r\n\r\n'),
    ('two-cl-long-first', P + b'Content-Length: 2\r\nContent-Length: 0\r\n\r\n+1'),
    ('two-cl-equal', P + b'Content-Length: 2\r\ncontent-length: 2\r\n\r\n+1'),
    ('cl-list', P + b'Content-Length: 0,2\r\n\r\n+1'),
    ('cl-sign', P + b'Content-Length: +2\r\n\r\n+1'),
    ('cl-overflow', P + b'Content-Length: 99999999999999999999\r\n\r\n'),
    ('te-not-chunked', GET + b'Transfer-Encoding: gzip, chunked\r\n\r\n'),
    ('two-te', P + b'Transfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n'),
    ('control-chunked', P + b'Transfer-Encoding: chunked\r\n\r\n2\r\n+1\r\n0\r\n\r\n'),
    ('control-chunked-other-case', P + b'Transfer-Encoding: Chunked\r\n\r\n2\r\n+1\r\n0\r\n\r\n'),
    ('control-content-length', P + b'Content-Length: 2\r\n\r\n+1'),
    ('cl-encoded-word', P + b'Content-Length: =?UTF-8?Q?2?=\r\n\r\n+1'),
    ('te-encoded-word', P + b'Transfer-Encoding: =?UTF-8?Q?chunked?=\r\n\r\n0\r\n\r\n'),
    ('cl-vertical-tab', P + b'Content-Length:\x0b2\r\n\r\n+1'),
    ('control-cl-ows', P + b'Content-Length:\t2 \t\r\n\r\n+1'),
    ('te-http10', P10 + b'Connection: keep-alive\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n'),
    # The response to HTTP/1.0 has no length, so without `Connection: keep-alive` it ends with the connection.
    ('control-cl-http10', P10 + b'Content-Length: 2\r\n\r\n+1'),
    ('te-obs-fold', P + b'Content-Length: 2\r\n Transfer-Encoding: chunked\r\n\r\n+1'),
    ('te-after-bare-cr', P + b'Content-Length: 2\rTransfer-Encoding: chunked\r\n\r\n+1'),
    ('te-after-bare-lf-request-line', b'POST /?query=SELECT+40000 HTTP/1.1\nTransfer-Encoding: chunked\r\nHost: localhost\r\nConnection: keep-alive\r\nContent-Length: 2\r\n\r\n+1'),
    ('te-after-bare-cr-request-line', b'POST /?query=SELECT+40000 HTTP/1.1\rTransfer-Encoding: chunked\r\nHost: localhost\r\nConnection: keep-alive\r\nContent-Length: 2\r\n\r\n+1'),
    ('te-after-bare-cr-empty-line', P + b'Content-Length: 2\r\n\rTransfer-Encoding: chunked\r\n+1'),
    # A proxy that ends the chunk-size line at the bare LF reads a different chunk.
    ('bare-lf-in-chunk-extension', P + b'Transfer-Encoding: chunked\r\n\r\n2;x=\n\r\n+1\r\n0\r\n\r\n'),
    ('control-chunk-extension', P + b'Transfer-Encoding: chunked\r\n\r\n2;x=y\r\n+1\r\n0\r\n\r\n'),
    # A proxy that parses the size with `strtoul(..., 16)` reads `0x2` as 2.
    ('junk-after-chunk-size', P + b'Transfer-Encoding: chunked\r\n\r\n0x2\r\n\r\n'),
    ('control-chunk-size-bws', P + b'Transfer-Encoding: chunked\r\n\r\n2 ;x=y\r\n+1\r\n0\r\n\r\n'),
    ('lf-in-request-line', b'POST /?query=SELECT+40000\nHTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\nContent-Length: 2\r\n\r\n+1'),
    ('te-http10-lowercase', b'POST /?query=SELECT+40000 http/1.0\r\nHost: localhost\r\nConnection: keep-alive\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n'),
    ('bare-lf-before-request-line', b'\n' + P + b'Content-Length: 2\r\n\r\n+1'),
    ('control-crlf-before-request-line', b'\r\n' + P + b'Content-Length: 2\r\n\r\n+1'),
    ('nul-in-field-name', P + b'Content-Length\x00: 5\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n'),
    # Folding stays valid in the headers of a multipart part.
    ('control-multipart-folded-part-header', b'POST /?query=SELECT+40000%2B%7Bp:UInt8%7D HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n'
        + b'Content-Type: multipart/form-data; boundary=XB\r\nContent-Length: ' + str(len(MULTIPART)).encode() + b'\r\n\r\n' + MULTIPART),
]


class Connection:
    def __init__(self, sock):
        self.sock = sock
        self.buf = b''

    def fill(self):
        chunk = self.sock.recv(4096)
        if not chunk:
            raise EOFError
        self.buf += chunk

    def read_until(self, sep):
        while sep not in self.buf:
            self.fill()
        end = self.buf.index(sep) + len(sep)
        out, self.buf = self.buf[:end], self.buf[end:]
        return out

    def read_exactly(self, n):
        while len(self.buf) < n:
            self.fill()
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def read_to_eof(self):
        try:
            while True:
                self.fill()
        except (EOFError, ConnectionResetError):
            pass
        out, self.buf = self.buf, b''
        return out


def read_response(conn):
    try:
        head = conn.read_until(b'\r\n\r\n')
    except (EOFError, ConnectionResetError):
        return 'none', b''
    lines = head[:-4].split(b'\r\n')
    status = lines[0].split(b' ')[1].decode()
    headers = {}
    for line in lines[1:]:
        name, _, value = line.partition(b':')
        headers[name.strip().lower()] = value.strip()
    try:
        if b'content-length' in headers:
            return status, conn.read_exactly(int(headers[b'content-length']))
        if headers.get(b'transfer-encoding', b'').lower() == b'chunked':
            body = b''
            while True:
                size = int(conn.read_until(b'\r\n')[:-2].split(b';')[0], 16)
                if size == 0:
                    conn.read_until(b'\r\n')
                    return status, body
                body += conn.read_exactly(size)
                conn.read_exactly(2)
        return status, conn.read_to_eof()
    except (EOFError, ConnectionResetError):
        return status, conn.buf


for name, request in CASES:
    print(f'=== {name} ===')
    sock = socket.create_connection((host, port), timeout=30)
    conn = Connection(sock)
    try:
        sock.sendall(request)
        status, body = read_response(conn)
        print('status:', status)
        if status == '200':
            match = re.search(rb'\b4000[01]\b', body)
            print('result:', match.group(0).decode() if match else 'none')
        elif status != 'none':
            error = body.decode(errors='replace').strip()
            print('error:', re.sub(r'^Code: \d+\. DB::Exception: | \(version [^)]*\)$', '', error))
        try:
            sock.sendall(SECOND)
            second = conn.read_to_eof()
        except (BrokenPipeError, ConnectionResetError):
            second = b''
        print('second-request-served:', b'42424242' in second)
    except socket.timeout:
        print('TIMED-OUT')
    finally:
        sock.close()
EOF
