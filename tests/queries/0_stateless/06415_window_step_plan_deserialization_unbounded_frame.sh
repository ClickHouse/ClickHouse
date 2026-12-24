#!/usr/bin/env bash
# The frame of a `Window` step read from a `QueryPlan` packet must not start at UNBOUNDED FOLLOWING or end at
# UNBOUNDED PRECEDING, which the parser forbids: such a plan is refused with `INCORRECT_DATA`, the server keeps
# serving, and the same plan with valid frames is executed. A client may declare its query as secondary, so both
# query kinds are sent.
# The raw protocol client is the one of 06155_system_one_plan_deserialization_header.sh.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

python3 - <<'PYEOF'
import os
import socket
E = os.environ.get
HOST, PORT = E("CLICKHOUSE_HOST", "127.0.0.1"), int(E("CLICKHOUSE_PORT_TCP", "9000"))
USER, PASSWORD = E("CLICKHOUSE_USER", "default"), E("CLICKHOUSE_PASSWORD", "")
DATABASE = E("CLICKHOUSE_DATABASE", "default")
CLIENT = "window step plan deserialization unbounded frame"
REVISION = 54482   # pinned, so the revision-gated fields of the handshake are fixed
VERSION = 21       # DBMS_MIN_SUPPORTED_QUERY_PLAN_SERIALIZATION_VERSION, pinned so the byte layout is fixed too
U8, U64 = b"\x01", b"\x04"   # BinaryTypeIndex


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

def skip_block(f):
    # A block from the server: the name of an external table, the block info, and the columns in the `Native` format.
    # Returns the number of rows.
    f.read(rv(f))
    while field := rv(f):   # the numbered fields of the block info: is_overflows, bucket_num, out_of_order_buckets
        f.read(1 if field == 1 else 4 if field == 2 else 4 * rv(f))
    columns, rows = rv(f), rv(f)
    for _ in range(columns):
        f.read(rv(f))                           # the name of the column
        type_ = f.read(rv(f)).decode().split("(")[0]
        f.read(1)                               # no custom serialization
        if type_ == "String":
            for _ in range(rows):
                f.read(rv(f))
        elif rows:
            f.read(rows * {"UInt8": 1, "Int8": 1, "Enum8": 1, "UInt32": 4, "DateTime": 4, "UInt64": 8, "Int64": 8}[type_])
    return rows

def last_packet(f):
    # Skip the packets of a running query up to the one that ends it, `Exception` or `EndOfStream`, counting the rows of the data.
    rows = 0
    while True:
        packet = rv(f)
        if packet in (1, 10, 14):   # Data, Log, ProfileEvents
            n = skip_block(f)
            rows += n if packet == 1 else 0
        elif packet == 3:           # Progress: seven numbers at this revision
            [rv(f) for _ in range(7)]
        elif packet == 6:           # ProfileInfo
            rv(f), rv(f), rv(f), f.read(1), rv(f), f.read(2), rv(f)
        else:
            return packet, rows

def run(label, query_kind, step, payload, columns, children=()):
    # A plan of a single step whose `children`, each `(step, payload, columns)`, have none, then the empty block that
    # ends the external tables of the query, so that the server executes the plan if it accepts it.
    plan_children = vu(len(children)) + b"".join(
        vu(0) + sb(child_step) + vu(0) + sb("") + header(child_columns) + vu(0) + child_payload
        for child_step, child_payload, child_columns in children)
    plan = (vu(VERSION) + vu(0) + b"\x00" + plan_children                 # version, max_threads, concurrency, children
            + sb(step) + vu(0) + sb("") + header(columns) + vu(0)          # name, per-step version, description, header, settings
            + payload + vu(0))                                             # the step itself, no sets
    qid = os.urandom(16).hex()
    info = (bytes([query_kind]) + sb(USER) + sb(qid) + sb("127.0.0.1:9000") + bytes(8) + b"\x01"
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
                  + vu(7) + b"\x00" + sb("SELECT 1") + sb("")   # 7 == QueryProcessingStage::QueryPlan
                  + vu(13) + plan
                  + vu(2) + sb("") + b"\x01\x00\x02\xff\xff\xff\xff\x00" + vu(0) + vu(0))   # Data, an empty block
        packet, rows = last_packet(f)
        if packet == 5:   # EndOfStream
            print(label, "executed", rows)
        elif packet == 2:   # Exception
            code = int.from_bytes(f.read(4), "little")
            print(label, {117: "INCORRECT_DATA"}.get(code, code))
        else:
            print(label, f"unexpected packet {packet}")

# A `Window` step (step version 0) computing `count()` as `c` over a `ReadNothing` step, with an empty PARTITION BY
# and ORDER BY. Frame flags: 1 = is_default, 2 = begin_preceding, 4 = end_preceding. Frame type ROWS = 0, boundary
# types Unbounded = 0, Current = 1, Offset = 2; the two offsets are binary Fields (type byte, then the value; UInt64 is
# type 1 with a VarUInt), Null unless given.
def window(frame_flags, begin_type, end_type, offsets=b"\x00" * 2):
    return (b"\x00" + sb("") + vu(0) + vu(0)                         # step flags, window name, PARTITION BY, ORDER BY
            + bytes([frame_flags, 0, begin_type, end_type]) + offsets
            + vu(1) + sb("c") + vu(0) + sb("count") + vu(0))          # one function: name, no arguments, count, no parameters

for query_kind, kind_name in ((1, "INITIAL_QUERY"), (2, "SECONDARY_QUERY")):
    for label, frame_flags, begin_type, end_type, offsets in (
            ("ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", 2, 0, 1, b"\x00" * 2),
            ("ROWS BETWEEN UNBOUNDED FOLLOWING AND CURRENT ROW", 0, 0, 1, b"\x00" * 2),
            ("ROWS BETWEEN CURRENT ROW AND UNBOUNDED PRECEDING", 6, 1, 0, b"\x00" * 2),
            ("ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", 2, 0, 0, b"\x00" * 2),
            ("ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING", 0, 2, 2, b"\x01\x01" + b"\x01\x02"),
            ("ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING", 6, 2, 2, b"\x01\x02" + b"\x01\x01")):
        run(f"{kind_name} {label}", query_kind, "Window", window(frame_flags, begin_type, end_type, offsets),
            [("a", U8), ("c", U64)], [("ReadNothing", b"", [("a", U8)])])
PYEOF

${CLICKHOUSE_CLIENT} --query "SELECT 'server alive', 1"
