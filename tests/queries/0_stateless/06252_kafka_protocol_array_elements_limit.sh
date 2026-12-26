#!/usr/bin/env bash

# The Kafka-compatible interface (`kafka_port`) limits the total number of array elements of a request: the handlers
# materialize every element as an object, which takes much more memory than its cheapest encoding on the wire.
# Also, `Metadata` is supported only up to the version 9, because the later versions identify topics by ids.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PYTHONPATH="$CUR_DIR/helpers" python3 - "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_KAFKA}" <<'EOF'
import sys

from kafka_protocol_client import Client

host, port = sys.argv[1], int(sys.argv[2])


def unsigned_varint(value):
    res = b""
    while value >= 0x80:
        res += bytes([(value & 0x7F) | 0x80])
        value >>= 7
    return res + bytes([value])


# `Metadata` of version 9 (a flexible version) with more than a million topics with empty names: every topic takes two bytes,
# the empty compact string and the empty tagged fields. The request fits into `kafka_protocol.max_request_size`.
n = 1_000_001
with Client(host, port) as client:
    try:
        client.send_message(client.header(3, 9) + b"\x00" + unsigned_varint(n + 1) + b"\x01\x00" * n + b"\x00\x00\x00\x00")
    except (BrokenPipeError, ConnectionResetError):
        pass
    print(f"{n} array elements: closed {client.is_closed_by_server()}")

# The advertised versions of `Metadata`.
with Client(host, port) as client:
    response = client.request(18, 0)
    assert response.int16() == 0
    for _ in range(response.int32()):
        key, min_version, max_version = response.int16(), response.int16(), response.int16()
        if key == 3:
            print(f"Metadata versions: {min_version}-{max_version}")
    print("a correct request after that:", client.api_versions())
EOF
