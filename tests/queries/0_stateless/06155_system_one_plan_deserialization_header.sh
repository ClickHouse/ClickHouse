#!/usr/bin/env bash
# A `system.one` read step of a query plan, `ReadFromSystemOne` or `ReadFromStorage`, produces a single `UInt8` column,
# so its output header must be exactly that column: a plan that declares another header is refused with `INCORRECT_DATA`
# while it is read, and so is a `ReadFromStorage` step of another storage. The server keeps serving, and well-formed
# plans are executed.
# Any other step whose declared output header differs from the header it produces is refused the same way, e.g. a
# `Limit` over a `ReadNothing` step, and so is a `Union` or an `IntersectOrExcept` step whose two inputs differ, and a
# `Join` step whose strictness or set operation does not fit its kind, whose kind has no condition but gets one, or whose
# outputs are not what the join can return.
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
U8, U16, U64, ARRAY, UNNAMED_TUPLE, NULLABLE = b"\x01", b"\x02", b"\x04", b"\x1e", b"\x1f", b"\x23"   # BinaryTypeIndex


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
            # `Nullable` is only `Nullable(UInt8)`: the null map and the values.
            f.read(rows * {"UInt8": 1, "Int8": 1, "Enum8": 1, "Nullable": 2, "UInt32": 4, "DateTime": 4, "UInt64": 8, "Int64": 8}[type_])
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

def run(label, step, payload, columns, children=(), step_version=0, query_kind=1):
    # A plan of a single step whose `children`, each `(step, payload, columns)`, have none.
    plan_children = vu(len(children)) + b"".join(
        vu(0) + sb(child_step) + vu(0) + sb("") + header(child_columns) + vu(0) + child_payload
        for child_step, child_payload, child_columns in children)
    plan = (vu(VERSION) + vu(0) + b"\x00" + plan_children                 # version, max_threads, concurrency, children
            + sb(step) + vu(step_version) + sb("") + header(columns) + vu(0)   # name, per-step version, description, header, settings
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
UNSPECIFIED, ANY, ALL, ASOF, SEMI, ANTI = b"\x00", b"\x02", b"\x03", b"\x04", b"\x05", b"\x06"   # JoinStrictness
NO_SET_OPERATION, INTERSECT_DISTINCT, EXCEPT_DISTINCT = b"\x00", b"\x01", b"\x02"   # JoinSetOperation

def join(nodes, inputs, outputs, sides=None, kind=CROSS, strictness=UNSPECIFIED, keys=(), optimized=False,
         after=None, set_operation=NO_SET_OPERATION):
    # A join whose actions after the join are `after`, by default the outputs. `sides` of the inputs, for the step version
    # 4 each with a position, and `set_operation` are not in the step version 0.
    after = outputs if after is None else after
    payload = b"\x00" + vu(1) + dag(nodes, inputs, outputs) + b"".join(sides or [])   # no flags, one DAG
    payload += vu(len(keys)) + b"".join(map(vu, keys)) + vu(0) + kind + strictness + b"\x00"   # no residual filter, default locality
    payload += set_operation if sides is not None else b""
    return payload + vu(len(after)) + b"".join(map(vu, after)) + bytes([optimized])   # actions after the join, optimizer flags

# `ASOF` needs a join condition, a join with a condition has a strictness, and there is no `FULL ANTI` join. The right
# side has a row, which a `FULL` or a `RIGHT ANTI` join returns as not joined.
KEY = b"\x04" + sb("equals(a, dummy)") + U8 + vu(2) + vu(0) + vu(1) + b"\x00" + sb("equals")   # a `FUNCTION` node
def run_join(label, kind, strictness, query_kind=1, keys=()):
    columns = [("a", U8), ("dummy", U8)]
    payload = join([inp(*column) for column in columns] + [KEY] * len(keys), [0, 1], [0, 1], None, kind, strictness, keys, optimized=True)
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

ALIAS, ARRAY_JOIN, FUNCTION = b"\x02", b"\x03", b"\x04"   # ActionsDAG::ActionType
def expr(action, name, type_, *args):
    # A node of a DAG over the nodes `args`, with its name and its type.
    function = sb(name.split("(")[0]) if action == FUNCTION else b""
    return name, type_, action + sb(name) + type_ + vu(len(args)) + b"".join(map(vu, args)) + b"\x00" + function

A, B, D = ("a", U8), ("b", U8), ("d", U8)
def join_of(exprs, outputs, left=(A,), right=(B,), version=0, **kwargs):
    # The payload and the columns of a join. The first nodes of its DAG are the columns of its inputs, `exprs` follow.
    inputs = [*left, *right]
    sides = None if version == 0 else [
        bytes([side]) + (vu(position) if version == 4 else b"")
        for side, columns in enumerate((left, right)) for position in range(len(columns))]
    payload = join([inp(*column) for column in inputs] + [e[2] for e in exprs], list(range(len(inputs))), outputs, sides, **kwargs)
    return payload, [(*inputs, *exprs)[i][:2] for i in outputs]

def check_join(label, exprs=(), outputs=(0, 1), left=(A,), right=(B,), version=0, refused=True, **kwargs):
    # A refused step is refused also in a secondary query.
    payload, columns = join_of(exprs, outputs, left, right, version, **kwargs)
    for query_kind in (1, 2) if refused else (1,):
        run(f"Join {label}" + (" secondary" if query_kind == 2 else ""), "Join", payload, columns,
            [("ReadNothing", b"", left), ("ReadNothing", b"", right)], version, query_kind)

EQUALS = expr(FUNCTION, "equals(a, b)", U8, 0, 1)
TO_NULLABLE = expr(FUNCTION, "toNullable(a)", NULLABLE + U8, 0)
# The outputs are computed from the actions after the join. An action that is an alias returns its argument.
C = expr(ALIAS, "c", U8, 0)
INNER_ALL = dict(kind=INNER, strictness=ALL, optimized=True)
check_join("well-formed version 4", version=4, refused=False)
for version, actions in ((0, []), (0, [0]), (0, [0, 0]), (2, [0]), (4, [0])):
    check_join(f"actions [{', '.join('ab'[i] for i in actions)}] version {version}", version=version, after=actions)
check_join("output expression", [EQUALS], [2], after=[0, 1], refused=False, **INNER_ALL)
check_join("actions [a AS c, b], outputs [a, b, d]", [C], [0, 2, 1], left=(A, D), after=[3, 2], **INNER_ALL)
check_join("actions [a AS c, b], outputs [c, a, b]", [C], [2, 0, 1], after=[2, 1], refused=False, **INNER_ALL)
check_join("actions [a AS c, b], outputs [a, b]", [C], after=[2, 1], refused=False, **INNER_ALL)
# An action after the join reads one side.
check_join("action of both sides", [EQUALS], [2], **INNER_ALL)
check_join("action of both sides not optimized", [EQUALS], [2], kind=INNER, strictness=ALL)
# An output of a step that is not optimized is an input, as is or with a changed type, and no input is returned twice.
CROSS_ALL = dict(kind=CROSS, strictness=ALL)   # a join that the optimizer reorders
check_join("not optimized changed type", [TO_NULLABLE], [2, 1], refused=False, **CROSS_ALL)
check_join("not optimized output listed twice", outputs=[0, 0, 1], refused=False, **CROSS_ALL)
check_join("not optimized input and its changed type", [TO_NULLABLE], [2, 0], **CROSS_ALL)
check_join("not optimized expression of both sides", [EQUALS], [2], after=[0, 1], **CROSS_ALL)
check_join("not optimized expression of one side", [expr(FUNCTION, "equals(a, a)", U8, 0, 0)], [2], after=[0, 1], **CROSS_ALL)
check_join("not optimized arrayJoin", [expr(ARRAY_JOIN, "arrayJoin(a)", U8, 0)], [2, 1], left=[("a", ARRAY + U8)], **CROSS_ALL)
# A `CROSS`, a comma and a `PASTE` join have no condition but an `indexHint`, which the join drops. Only a `LEFT` or a
# `RIGHT` join is `SEMI` or `ANTI`.
for name, kind, strictness in (("Cross", CROSS, UNSPECIFIED), ("Comma", COMMA, UNSPECIFIED), ("Paste", PASTE, ALL)):
    check_join(f"{name} with a key", kind=kind, strictness=strictness, keys=[0], optimized=True)
    check_join(f"{name} with an index hint", [expr(FUNCTION, "indexHint(a)", U8, 0)], kind=kind, strictness=strictness, keys=[2], optimized=True, refused=False)
check_join("Left SEMI", kind=LEFT, strictness=SEMI, optimized=True, refused=False)
check_join("Right ANTI", kind=RIGHT, strictness=ANTI, optimized=True, refused=False)
check_join("Inner SEMI", kind=INNER, strictness=SEMI, optimized=True)
check_join("Inner ANTI", kind=INNER, strictness=ANTI, optimized=True)
check_join("Full SEMI", kind=FULL, strictness=SEMI, optimized=True)
check_join("Cross SEMI not optimized", kind=CROSS, strictness=SEMI)
check_join("Cross ANTI not optimized", kind=CROSS, strictness=ANTI)
check_join("Comma SEMI not optimized", kind=COMMA, strictness=SEMI)
# `INTERSECT DISTINCT` is an `INNER ANY` join, and `EXCEPT DISTINCT` a `LEFT ANTI` or a `RIGHT ANTI` one.
SET_KEY = dict(exprs=[expr(FUNCTION, "isNotDistinctFrom(a, b)", U8, 0, 1)], version=2, keys=[2], optimized=True)
check_join("Inner ANY INTERSECT DISTINCT", outputs=[0], kind=INNER, strictness=ANY, set_operation=INTERSECT_DISTINCT, refused=False, **SET_KEY)
check_join("Left ANTI EXCEPT DISTINCT", outputs=[0], kind=LEFT, strictness=ANTI, set_operation=EXCEPT_DISTINCT, refused=False, **SET_KEY)
check_join("Right ANTI EXCEPT DISTINCT", outputs=[1], kind=RIGHT, strictness=ANTI, set_operation=EXCEPT_DISTINCT, refused=False, **SET_KEY)
check_join("Cross ALL INTERSECT DISTINCT", version=2, strictness=ALL, set_operation=INTERSECT_DISTINCT, optimized=True)
check_join("Inner ALL EXCEPT DISTINCT", outputs=[0], kind=INNER, strictness=ALL, set_operation=EXCEPT_DISTINCT, **SET_KEY)

def node(step, columns, payload, *children):
    return vu(len(children)) + b"".join(children) + sb(step) + vu(0) + sb("") + header(columns) + vu(0) + payload

def body(root, sets):
    return vu(0) + b"\x00" + root + sets   # max_threads, concurrency, the steps, the sets

# The step above a join reads only one of its outputs, and the join still returns what that output is computed from.
DUMMY = ("dummy", U8)
for label, e, outputs, actions, read in (
        ("a changed type of another output", expr(FUNCTION, "toNullable(dummy)", NULLABLE + U8, 0), [0, 2, 1], [0, 1], 1),
        ("an output listed twice", C, [0, 1, 0], [0, 1], 2),
        ("the argument of an alias", C, [2, 0, 1], [2, 1], 1),
        ("the argument of an alias that is also returned", C, [2, 0, 1], [2, 0, 1], 1)):
    payload, columns = join_of([e], outputs, [DUMMY], [B], after=actions, kind=LEFT, strictness=ALL, optimized=True)
    root = node("Expression", [columns[read]], dag([inp(*column) for column in columns], [0, 1, 2], [read]),
                node("Join", columns, payload, node("ReadFromSystemOne", [DUMMY], b""), node("ReadNothing", [B], b"")))
    send(f"Join under a step that reads {label}", vu(VERSION) + body(root, vu(0)))
PYEOF

${CLICKHOUSE_CLIENT} --query "SELECT 'server alive', 1"
