#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the secure port (`https_port`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `http_host` and `tls_sni` tell under which host name the initial query addressed the cluster, so they
# are forwarded with the query whatever its interface becomes on the way. The interface of a query that
# came over HTTP does not stay `HTTP`: a server that got the query through a cluster with a secret
# forwards it as `TCP_Interserver`, and the web terminal runs it as `Local`.

# The server is addressed under host names that are unique to this run of the test.
SUFFIX="${CLICKHOUSE_DATABASE//_/-}.test"

# The values contain the name of the test database and the port of the server: make them stable.
NORMALIZED="
    replaceOne(replaceOne(http_host, '.${SUFFIX}', ''), ':${CLICKHOUSE_PORT_HTTPS}', ':https_port') AS host,
    replaceOne(tls_sni, '.${SUFFIX}', '') AS sni"

echo "Two hops over a cluster with a secret"

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE hop1 AS system.processes ENGINE = Distributed(test_cluster_interserver_secret, system, processes);
    CREATE TABLE hop2 AS hop1 ENGINE = Distributed(test_cluster_interserver_secret, currentDatabase(), hop1);"

# The query on a shard of `hop2` (depth 1) and the query that it sends to a shard of `hop1` (depth 2).
NAME="hops.${SUFFIX}"
${CLICKHOUSE_CURL} -sSk --connect-to "${NAME}:${CLICKHOUSE_PORT_HTTPS}:${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTPS}" \
    "https://${NAME}:${CLICKHOUSE_PORT_HTTPS}/?${CLICKHOUSE_URL_PARAMS}" -d "
    SELECT DISTINCT distributed_depth, interface, ${NORMALIZED}
    FROM hop2
    WHERE initial_query_id = initialQueryID() AND NOT is_initial_query
    ORDER BY ALL
    SETTINGS prefer_localhost_replica = 0"

echo "Web terminal"

# Runs a query in a web terminal session that is opened under the given host name.
python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_HTTPS}" "terminal.${SUFFIX}" \
    "SELECT 'the query ' || 'is finished' FROM remote('127.0.0.2', system.one) SETTINGS log_comment = '${CLICKHOUSE_DATABASE}_webterminal'" \
    "the query is finished" <<'EOF'
import base64
import json
import os
import socket
import ssl
import struct
import sys
import time

host, port, name, query, needle = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5].encode()


def recv_exact(sock, n):
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("connection closed")
        buf += chunk
    return buf


def send_frame(sock, opcode, payload):
    mask = os.urandom(4)
    masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    if len(payload) < 126:
        header = bytes([0x80 | opcode, 0x80 | len(payload)])
    else:
        header = bytes([0x80 | opcode, 0x80 | 126]) + struct.pack(">H", len(payload))
    sock.sendall(header + mask + masked)


def read_frame(sock):
    header = recv_exact(sock, 2)
    opcode = header[0] & 0x0F
    length = header[1] & 0x7F
    if length == 126:
        length = struct.unpack(">H", recv_exact(sock, 2))[0]
    elif length == 127:
        length = struct.unpack(">Q", recv_exact(sock, 8))[0]
    return opcode, recv_exact(sock, length)


def read_until(sock, done, timeout):
    """Accumulate the terminal output until `done` accepts it."""
    deadline = time.monotonic() + timeout
    output = b""
    while not done(output):
        if time.monotonic() > deadline:
            raise TimeoutError(f"unexpected terminal output: {output[-500:]!r}")
        opcode, payload = read_frame(sock)
        if opcode == 0x08:
            raise EOFError(f"closed by the server: {payload!r}")
        if opcode == 0x09:
            send_frame(sock, 0x0A, payload)
        elif opcode == 0x02:
            output += payload
    return output


context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
context.check_hostname = False
context.verify_mode = ssl.CERT_NONE

with socket.create_connection((host, port), timeout=120) as connection:
    with context.wrap_socket(connection, server_hostname=name) as sock:
        key = base64.b64encode(os.urandom(16)).decode()
        request = (
            f"GET /webterminal HTTP/1.1\r\n"
            f"Host: {name}:{port}\r\n"
            f"Origin: https://{name}:{port}\r\n"
            f"Upgrade: websocket\r\n"
            f"Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            f"Sec-WebSocket-Version: 13\r\n\r\n"
        )
        sock.sendall(request.encode())
        response = b""
        while b"\r\n\r\n" not in response:
            response += recv_exact(sock, 1)
        assert response.startswith(b"HTTP/1.1 101"), response

        send_frame(sock, 0x01, json.dumps({"type": "auth", "user": "default", "password": ""}).encode())
        read_until(sock, lambda output: b":) " in output, 60)

        send_frame(sock, 0x02, (query + "\r").encode())
        # The result of the query, and then the prompt for the next one: the query is finished by then.
        # Both can arrive in one frame.
        read_until(sock, lambda output: needle in output and b":) " in output.split(needle, 1)[1], 60)
        send_frame(sock, 0x08, b"")
EOF

# The query in the terminal and the query that it sent to the shard.
for _ in $(seq 1 60)
do
    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log"
    count=$(${CLICKHOUSE_CLIENT} -q "
        SELECT uniqExact(is_initial_query) FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND log_comment = currentDatabase() || '_webterminal'")
    [ "$count" -ge 2 ] && break
    sleep 0.5
done

${CLICKHOUSE_CLIENT} -q "
    SELECT DISTINCT is_initial_query, interface, ${NORMALIZED}
    FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND log_comment = currentDatabase() || '_webterminal'
    ORDER BY ALL"
