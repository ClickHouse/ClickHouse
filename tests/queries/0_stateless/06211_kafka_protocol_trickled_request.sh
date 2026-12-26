#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`) closes the connection of a client that sends a request so slowly,
# a byte at a time, that the whole request does not arrive in `kafka_protocol.request_receive_timeout_ms` (10 s in tests),
# although the connection never stays idle for long.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" <<'EOF'
import socket
import struct
import sys
import time

from kafka_protocol_client import Client

host, port = sys.argv[1], int(sys.argv[2])

with Client(host, port) as client:
    client.sock.settimeout(0.05)
    # A request of 1000 bytes at a byte per 50 ms would take 50 s.
    client.sock.sendall(struct.pack(">i", 1000))
    closed = False
    start = time.monotonic()
    while not closed and time.monotonic() - start < 40:
        try:
            client.sock.sendall(b"\x00")
            closed = client.sock.recv(1) == b""
        except socket.timeout:
            pass
        except OSError:
            closed = True
    print("trickled request: closed", closed)

with Client(host, port) as client:
    print("a correct request after that:", client.api_versions())
EOF
