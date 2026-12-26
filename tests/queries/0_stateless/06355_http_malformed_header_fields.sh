#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A request whose header section is malformed or incomplete is answered with 400 Bad Request, and the
# server stays up. `readHeaders` reports every such input as a `Poco::Net::MessageException`, which the
# server answers with that status (src/Server/HTTP/ReadHeaders.h, lines 34 to 36; RFC 9110, section
# 15.5.1 gives 400 for malformed request syntax). The grammar is RFC 9112, section 5:
# `field-name ":" OWS field-value OWS`, the name a non-empty token, the section closed by an empty line.
# So a field line that begins with the colon and a field line without any colon are both malformed, and
# a header section whose last field line is cut short is incomplete.
#
# curl sends none of these: it rejects a header with an empty name or without a colon, and it always
# terminates the head it writes. The requests are written on a raw socket instead, each one half-closed
# so that the server answers a cut head at once (as in 05243_values_truncated_http_body.sh).
#
# The last case is the other side of the same parser: the two fields that frame the body are kept as
# received apart from the optional whitespace around the value, so a `Content-Length` with a trailing
# tab still frames the body and the query in that body runs. Were the tab kept, `checkBodyFraming`
# would reject the field as not a decimal number instead.

python3 - "$CLICKHOUSE_HOST" "$CLICKHOUSE_PORT_HTTP" <<'PY'
import socket
import sys

host, port = sys.argv[1], int(sys.argv[2])

# A valid request line and one valid field, so every case below reaches the field line that is at stake.
HEAD = "GET /?query=SELECT%201 HTTP/1.1\r\nHost: h\r\n"


def send(request):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(30)
    s.connect((host, port))
    s.sendall(request.encode())
    # Half-close: what was not sent never arrives, so the server does not wait for the rest of the head.
    s.shutdown(socket.SHUT_WR)
    data = b""
    while True:
        try:
            chunk = s.recv(4096)
        except socket.timeout:
            data += b"TIMED-OUT-WAITING-FOR-RESPONSE"
            break
        if not chunk:
            break
        data += chunk
    s.close()
    return data


def body(data):
    """The response body with the chunked framing taken off: the response framing is not at stake here."""
    head, _, rest = data.partition(b"\r\n\r\n")
    if b"chunked" not in head.lower():
        return rest
    out = b""
    while True:
        size_line, _, rest = rest.partition(b"\r\n")
        size = int(size_line.split(b";")[0], 16)
        if not size:
            return out
        out, rest = out + rest[:size], rest[size + 2:]


def case(label, request, with_body=False):
    data = send(request)
    code = data.split(b" ")[1].decode() if data.startswith(b"HTTP/") else "no-http-response"
    print(label + ": " + (code + " " + body(data).decode().strip() if with_body else code))


case("empty-field-name", HEAD + ": v\r\n\r\n")
case("field-line-without-a-colon", HEAD + "NoColon\r\n\r\n")
case("cut-inside-the-field-name", HEAD + "Trunc")
case("cut-after-the-colon", HEAD + "Trunc:")
case("cut-inside-the-field-value", HEAD + "Trunc: bar")
case("framing-field-with-trailing-ows",
     "POST / HTTP/1.1\r\nHost: h\r\nContent-Length: 8\t\r\n\r\nSELECT 1", True)
PY

echo "server-alive: $($CLICKHOUSE_CLIENT -q 'SELECT 1')"
