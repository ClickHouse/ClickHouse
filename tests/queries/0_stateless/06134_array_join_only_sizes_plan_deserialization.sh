#!/usr/bin/env bash
# a forged plan can mark any UInt64 column as the sizes of an array, the sum of the sizes must not wrap around

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t_wrap (id UInt64, x UInt64) ENGINE = Memory;
    INSERT INTO t_wrap VALUES (1, 60000), (2, 18446744073709491626);
    CREATE TABLE t_ok (id UInt64, x UInt64) ENGINE = Memory;
    INSERT INTO t_ok VALUES (1, 2), (2, 3);"

python3 - <<'PYEOF'
import os
import socket
import struct
E = os.environ.get
HOST, PORT = E("CLICKHOUSE_HOST", "127.0.0.1"), int(E("CLICKHOUSE_PORT_TCP", "9000"))
USER, PASSWORD = E("CLICKHOUSE_USER", "default"), E("CLICKHOUSE_PASSWORD", "")
DATABASE = E("CLICKHOUSE_DATABASE", "default")
CLIENT = "array join only sizes plan deserialization"
REVISION = 54482   # pinned, so the revision-gated fields of the handshake are fixed
VERSION = 22       # the first plan version with the sizes-only columns of `ArrayJoin`
U64 = b"\x04"      # BinaryTypeIndex
NUL = b"\x00"


def vu(x):
    out = bytearray()
    while True:
        out.append((x & 0x7F) | (0x80 if x > 0x7F else 0))
        x >>= 7
        if not x:
            return bytes(out)

def sb(s):
    return vu(len(s)) + s.encode()

def rv(f):
    x = shift = 0
    while True:
        c = f.read(1)[0]
        x |= (c & 0x7F) << shift
        shift += 7
        if not c & 0x80:
            return x

def skip_hello(f):
    assert rv(f) == 0
    for kind in "SVVVVSSVSS":   # name, 4 versions, timezone, display name, patch, 2 chunked modes
        rv(f) if kind == "V" else f.read(rv(f))
    for _ in range(rv(f) * 2):  # password complexity rules, two strings each
        f.read(rv(f))
    f.read(8)                   # nonce
    while f.read(rv(f)):        # server settings, an empty name terminates
        rv(f)
        f.read(rv(f))
    rv(f), rv(f)                # query plan serialization and cluster function versions

def header(columns):
    return vu(len(columns)) + b"".join(sb(n) + t for n, t in columns)

def node(step, step_version, payload, out_columns, children=()):
    # children, step name, step version, description, header, no settings, payload
    out = vu(len(children)) + b"".join(children)
    return out + sb(step) + vu(step_version) + sb("") + header(out_columns) + vu(0) + payload

def forge(label, table, flags):
    read = node("ReadFromTable", 0, sb(table) + NUL, [("id", U64), ("x", U64)])
    # flags, the array joined column x, which is sizes-only
    root = node("ArrayJoin", 1, bytes([flags]) + vu(1) + sb("x") + b"\x01", [("id", U64)], [read])
    plan = vu(VERSION) + vu(0) + NUL + root + vu(0)   # version, max_threads, concurrency, the plan, no sets
    qid = os.urandom(16).hex()
    info = (b"\x01" + sb(USER) + sb(qid) + sb("127.0.0.1:9000") + bytes(8) + b"\x01"
            + sb("os_user") + sb("host") + sb(CLIENT) + vu(24) + vu(9) + vu(REVISION) + sb("")
            + vu(0) + vu(1) + bytes(7))   # depth, patch, no tracing/replicas/script/jwt
    with socket.socket() as s:
        s.settimeout(60)
        s.connect((HOST, PORT))
        f = s.makefile("rb")
        s.sendall(vu(0) + sb(CLIENT) + vu(24) + vu(9) + vu(REVISION)
                  + sb(DATABASE) + sb(USER) + sb(PASSWORD))
        skip_hello(f)
        s.sendall(sb("") + sb("notchunked") + sb("notchunked") + vu(0)   # addendum
                  + vu(1) + sb(qid) + info + sb("") + sb("") + sb("")
                  + vu(7) + NUL + sb("SELECT 1") + sb("")   # 7 == QueryProcessingStage::QueryPlan
                  + vu(13) + plan
                  # an empty `Data` block ends the external tables
                  + vu(2) + sb("") + vu(1) + NUL + vu(2) + struct.pack("<i", -1) + vu(0) + vu(0) + vu(0))
        code = None
        packet = rv(f)
        if packet == 2:   # 2 == Protocol::Server::Exception, thrown while building the plan
            code = int.from_bytes(f.read(4), "little")
        else:
            # the packets are not parsed, as in 05791_aggregating_step_argument_types.sh
            data = bytes([packet])
            while True:
                s.settimeout(1 if data.endswith(b"\x05") else 60)
                try:
                    chunk = f.read1(65536)
                except socket.timeout:
                    # nothing came after `EndOfStream` (5): the query is done
                    if data.endswith(b"\x05"):
                        break
                    print(label, "timeout")
                    return
                if not chunk:
                    print(label, "connection lost")
                    return
                data += chunk
                position = data.find(b"\x0dDB::Exception")
                if position >= 4:
                    code = int.from_bytes(data[position - 4:position], "little")
                    break
        names = {117: "INCORRECT_DATA", 128: "TOO_LARGE_ARRAY_SIZE"}
        print(label, "accepted" if code is None else names.get(code, code))

ONLY_SIZES, ELEMENT_FILTER = 32, 8
forge("sizes wrap around", "t_wrap", ONLY_SIZES)
forge("element filter with sizes-only columns", "t_ok", ONLY_SIZES | ELEMENT_FILTER)
forge("well-formed", "t_ok", ONLY_SIZES)
PYEOF

# the server has to be serving after each refusal
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM numbers(3)"
