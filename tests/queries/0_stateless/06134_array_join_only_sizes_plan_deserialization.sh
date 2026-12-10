#!/usr/bin/env bash
# a forged plan can mark any UInt64 column as the sizes of an array, and can add an element filter to such a step

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_wrap (id UInt64, x UInt64) ENGINE = Memory; INSERT INTO t_wrap VALUES (1, 60000), (2, 18446744073709491626)"

python3 - <<'PYEOF'
import os
import socket
E = os.environ.get
USER = E("CLICKHOUSE_USER", "default")
U64, NUL = b"\x04", b"\x00"   # BinaryTypeIndex of UInt64

def vu(x):
    return bytes([x & 0x7F | 0x80]) + vu(x >> 7) if x > 0x7F else bytes([x])

def sb(s):
    return vu(len(s)) + s.encode()

def node(step, step_version, payload, columns, children=()):
    # children, step name, step version, description, header, no settings, payload
    return (vu(len(children)) + b"".join(children) + sb(step) + vu(step_version) + sb("")
            + vu(len(columns)) + b"".join(sb(name) + U64 for name in columns) + vu(0) + payload)

def forge(label, flags):
    read = node("ReadFromTable", 0, sb("t_wrap") + NUL, ["id", "x"])
    # flags, the array joined column x, which is sizes-only
    root = node("ArrayJoin", 1, bytes([flags]) + vu(1) + sb("x") + b"\x01", ["id"], [read])
    plan = vu(22) + vu(0) + NUL + root + vu(0)   # plan version, max_threads, concurrency, the plan, no sets
    client = sb("forged plan") + vu(24) + vu(9) + vu(54482)   # the revision is pinned, so the fields below are fixed
    info = (b"\x01" + sb(USER) + sb("") + sb("127.0.0.1:9000") + bytes(8) + b"\x01" + sb("os_user") + sb("host")
            + client + sb("") + vu(0) + vu(1) + bytes(7))   # depth, patch, no tracing/replicas/script/jwt
    address = E("CLICKHOUSE_HOST", "127.0.0.1"), int(E("CLICKHOUSE_PORT_TCP", "9000"))
    with socket.create_connection(address, timeout=60) as s:
        # the hello, the addendum and the query go at once: the reply of the server to the hello is not parsed
        s.sendall(vu(0) + client + sb(E("CLICKHOUSE_DATABASE", "default")) + sb(USER) + sb(E("CLICKHOUSE_PASSWORD", ""))
                  + sb("") + sb("notchunked") + sb("notchunked") + vu(0)
                  + vu(1) + sb("") + info + sb("") + sb("") + sb("")
                  + vu(7) + NUL + sb("SELECT 1") + sb("")   # 7 == QueryProcessingStage::QueryPlan
                  + vu(13) + plan
                  # an empty `Data` block ends the external tables
                  + vu(2) + sb("") + vu(1) + NUL + vu(2) + b"\xff" * 4 + vu(0) + vu(0) + vu(0))
        # the code is before the name of the exception; a timeout or a lost connection fails the test
        data = b""
        while (position := data.find(b"\x0dDB::Exception")) < 4:
            chunk = s.recv(65536)
            assert chunk, "connection lost"
            data += chunk
        code = int.from_bytes(data[position - 4:position], "little")
        print(label, {117: "INCORRECT_DATA", 128: "TOO_LARGE_ARRAY_SIZE"}.get(code, code))

forge("sizes wrap around", 32)
forge("element filter with sizes-only columns", 32 | 8)
PYEOF
