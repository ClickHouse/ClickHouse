#!/usr/bin/env bash
# A `system.one` read step of a query plan, `ReadFromSystemOne` or `ReadFromStorage`, produces a single `UInt8` column,
# so its output header must be exactly that column: a plan that declares another header is refused with `INCORRECT_DATA`
# while it is read, and so is a `ReadFromStorage` step of another storage. The server keeps serving, and well-formed
# plans are executed.
# Any other step whose declared output header differs from the header it produces is refused the same way, e.g. a
# `Limit` over a `ReadNothing` step, and so is a `Union` or an `IntersectOrExcept` step whose two inputs differ, and a
# `Join` step whose strictness does not fit its kind.
# A `Join` step with a residual filter is valid, also as an input of another join, and the filter is applied.
# The raw protocol client is the one of 05770_filling_step_interpolate_forged_types.sh.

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
CLIENT = "system one plan deserialization header"
REVISION = 54482   # pinned, so the revision-gated fields of the handshake are fixed
VERSION = 21       # DBMS_MIN_SUPPORTED_QUERY_PLAN_SERIALIZATION_VERSION, pinned so the byte layout is fixed too
U8, U16, U64, UNNAMED_TUPLE, NULLABLE = b"\x01", b"\x02", b"\x04", b"\x1f", b"\x23"   # BinaryTypeIndex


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

def run(label, step, payload, columns, children=(), query_kind=1):
    # A plan of a single step whose `children`, each `(step, payload, columns)`, have none.
    plan_children = vu(len(children)) + b"".join(
        vu(0) + sb(child_step) + vu(0) + sb("") + header(child_columns) + vu(0) + child_payload
        for child_step, child_payload, child_columns in children)
    plan = (vu(VERSION) + vu(0) + b"\x00" + plan_children                 # version, max_threads, concurrency, children
            + sb(step) + vu(0) + sb("") + header(columns) + vu(0)          # name, per-step version, description, header, settings
            + payload + vu(0))                                             # the step itself, no sets
    send(label, plan, query_kind)

def send(label, plan, query_kind=1):
    # A query with `plan`, then the empty block that ends the external tables of the query, so that the server executes
    # the plan if it accepts it. `query_kind` 2 declares a secondary query, which any client can do.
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

HEADERS = [
    ("UInt8", [("dummy", U8)]),
    ("Nullable(UInt64)", [("dummy", NULLABLE + U64)]),
    ("Nullable(UInt8)", [("dummy", NULLABLE + U8)]),
    ("Tuple(UInt8)", [("dummy", UNNAMED_TUPLE + vu(1) + U8)]),
    ("two columns", [("dummy", U8), ("x", U8)]),
    ("no columns", []),
]
# A registered step is read by its name, whichever step the planner builds for `system.one`.
for step, payload in (("ReadFromSystemOne", b""), ("ReadFromStorage", sb("SystemOne"))):
    for label, columns in HEADERS:
        run(f"{step} {label}", step, payload, columns)
run("ReadFromStorage of another storage", "ReadFromStorage", sb("Memory"), [("dummy", U8)])
# A `ReadNothing` step produces the header it declares, and a `Limit` step the header of its input.
for label, columns in (("a UInt8", [("a", U8)]), ("other name", [("b", U8)]), ("other type", [("a", U16)]),
                       ("no columns", [])):
    run(f"Limit {label}", "Limit", b"\x00\x01\x00", columns, [("ReadNothing", b"", [("a", U8)])])   # flags, limit 1, offset 0
# The two inputs of a `Union` or an `IntersectOrExcept` step must have the same header.
for step, payload in (("Union", b"\x00"), ("IntersectOrExcept", b"\x01")):   # no flags, EXCEPT ALL
    for label, second in (("a UInt8", [("a", U8)]), ("other name", [("b", U8)]), ("other type", [("a", U16)]),
                          ("two columns", [("a", U8), ("b", U8)])):
        run(f"{step} {label}", step, payload, [("a", U8)], [("ReadNothing", b"", [("a", U8)]), ("ReadNothing", b"", second)])

def inp(name, type_):
    return b"\x00" + sb(name) + type_ + vu(0) + b"\x00"   # an `INPUT` node: no children, no column

def dag(nodes, inputs, outputs):
    return (vu(len(nodes)) + b"".join(nodes) + vu(len(inputs)) + b"".join(map(vu, inputs))
            + vu(len(outputs)) + b"".join(map(vu, outputs)))

INNER, LEFT, RIGHT, FULL, CROSS, COMMA, PASTE = (bytes([kind]) for kind in range(7))   # JoinKind
UNSPECIFIED, ALL, ASOF, ANTI = b"\x00", b"\x03", b"\x04", b"\x06"   # JoinStrictness

def join(nodes, inputs, outputs, kind, strictness, keys, residual=(), optimized=True):
    # A join whose actions after the join are the outputs.
    payload = b"\x00" + vu(1) + dag(nodes, inputs, outputs)   # no flags, one DAG
    payload += vu(len(keys)) + b"".join(map(vu, keys)) + vu(len(residual)) + b"".join(map(vu, residual))
    payload += kind + strictness + b"\x00"   # default locality
    return payload + vu(len(outputs)) + b"".join(map(vu, outputs)) + bytes([optimized])   # actions after the join, optimizer flags

# `ASOF` needs a join condition, a join with a condition has a strictness, and there is no `FULL ANTI` join. The right
# side has a row, which a `FULL` or a `RIGHT ANTI` join returns as not joined.
KEY = b"\x04" + sb("equals(a, dummy)") + U8 + vu(2) + vu(0) + vu(1) + b"\x00" + sb("equals")   # a `FUNCTION` node
def run_join(label, kind, strictness, query_kind=1, keys=()):
    columns = [("a", U8), ("dummy", U8)]
    payload = join([inp(*column) for column in columns] + [KEY] * len(keys), [0, 1], [0, 1], kind, strictness, keys)
    run(f"Join {label}" + (" secondary" if query_kind == 2 else ""), "Join", payload, columns,
        [("ReadNothing", b"", columns[:1]), ("ReadFromSystemOne", b"", columns[1:])], query_kind=query_kind)

run_join("Comma UNSPECIFIED", COMMA, UNSPECIFIED)
run_join("Paste ALL", PASTE, ALL)
run_join("Full ALL with a key", FULL, ALL, keys=[2])
run_join("Right ANTI with a key", RIGHT, ANTI, keys=[2])
for query_kind in (1, 2):
    for name, kind in (("Cross", CROSS), ("Comma", COMMA), ("Paste", PASTE)):
        run_join(f"{name} ASOF", kind, ASOF, query_kind)
    for name, kind in (("Inner", INNER), ("Left", LEFT), ("Right", RIGHT), ("Full", FULL)):
        run_join(f"{name} UNSPECIFIED", kind, UNSPECIFIED, query_kind)
    run_join("Full ANTI with a key", FULL, ANTI, query_kind, keys=[2])

def node(step, columns, payload, *children):
    return vu(len(children)) + b"".join(children) + sb(step) + vu(0) + sb("") + header(columns) + vu(0) + payload

def body(root, sets):
    return vu(0) + b"\x00" + root + sets   # max_threads, concurrency, the steps, the sets

# Two nested joins whose order is not chosen yet. The inner one returns the row of `system.one` as not joined, and its
# residual filter is `dummy`, which is 0, or `equals(dummy, dummy)`.
A8, D8, C8 = ("a", U8), ("dummy", U8), ("c", U8)
def equals(columns, left, right):
    name = f"equals({columns[left][0]}, {columns[right][0]})"
    return b"\x04" + sb(name) + U8 + vu(2) + vu(left) + vu(right) + b"\x00" + sb("equals")
for label, residual in (("drops", 1), ("keeps", 3)):
    inner = node("Join", [A8, D8],
                 join([inp(*A8), inp(*D8), KEY, equals([A8, D8], 1, 1)], [0, 1], [0, 1], RIGHT, ALL, [2], [residual], optimized=False),
                 node("ReadNothing", [A8], b""), node("ReadFromSystemOne", [D8], b""))
    outer = node("Join", [A8, D8, C8],
                 join([inp(*A8), inp(*D8), inp(*C8), equals([A8, D8, C8], 1, 2)], [0, 1, 2], [0, 1, 2], LEFT, ALL, [3], optimized=False),
                 inner, node("ReadNothing", [C8], b""))
    send(f"Join over a join whose residual filter {label} the row", vu(VERSION) + body(outer, vu(0)))
PYEOF

${CLICKHOUSE_CLIENT} --query "SELECT 'server alive', 1"
