#!/usr/bin/env bash
# A `system.one` read step of a query plan, `ReadFromSystemOne` or `ReadFromStorage`, produces a single `UInt8` column,
# so its output header must be exactly that column: a plan that declares another header is refused with `INCORRECT_DATA`
# while it is read, and so is a `ReadFromStorage` step of another storage. The server keeps serving, and well-formed
# plans are executed.
# Any other step whose declared output header differs from the header it produces is refused the same way, e.g. a
# `Limit` over a `ReadNothing` step, and so is a `Union` or an `IntersectOrExcept` step whose two inputs differ, a `Join`
# step whose DAG does not match its inputs or has no outputs, and a plan, or the plan of a set, whose root step has no output.
# A `Join` step is also refused when its outputs are not computed from its actions after the join, when one of these
# actions reads both sides, when it is not optimized and an output is an expression or repeats an input, or when a `CROSS`,
# comma or `PASTE` join has keys or is `ASOF`. All of this holds also in a plan that the client declares a secondary query.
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
            # `Nullable` is only `Nullable(UInt8)`: the null map and the values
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
            print(label, {117: "INCORRECT_DATA", 352: "AMBIGUOUS_COLUMN_NAME"}.get(code, code))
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
UNSPECIFIED, ALL, ASOF, SEMI, ANTI = b"\x00", b"\x03", b"\x04", b"\x05", b"\x06"   # JoinStrictness

def join(nodes, inputs, outputs, sides=None, after=None, kind=CROSS, strictness=UNSPECIFIED, keys=(), optimized=False):
    # A join whose actions after the join are `after`, by default the outputs. `sides` of the inputs is for the step version 2.
    payload = b"\x00" + vu(1) + dag(nodes, inputs, outputs) + b"".join(sides or [])   # no flags, one DAG
    payload += vu(len(keys)) + b"".join(map(vu, keys)) + vu(0) + kind + strictness + b"\x00"   # no residual filter, default locality
    payload += b"\x00" if sides is not None else b""   # no set operation
    after = outputs if after is None else after
    # The actions after the join, the optimizer flags: bit 0 tells that the join order is already chosen.
    return payload + vu(len(after)) + b"".join(map(vu, after)) + bytes([optimized])

# The inputs of the `ActionsDAG` of a `Join` step must be the columns of its two inputs, and it must have outputs, also in
# a plan of a secondary query.
AB = [inp("a", U8), inp("b", U8)]
AAB = [inp("a", U8), inp("a", U8), inp("b", U8)]
for label, nodes, outputs, left, right, sides in (
        ("well-formed", AB, [0, 1], [("a", U8)], [("b", U8)], None),
        ("well-formed version 2", AB, [0, 1], [("a", U8)], [("b", U8)], [b"\x00", b"\x01"]),
        ("missing DAG input", [], [], [("a", U8)], [], None),
        ("extra column", AB, [0, 1], [("a", U8)], [("b", U8), ("c", U8)], None),
        ("extra column version 2", AB, [0, 1], [("a", U8), ("x", U8)], [("b", U8)], [b"\x00", b"\x01"]),
        ("input not in headers", AB, [0, 1], [("a", U8)], [("c", U8)], None),
        ("duplicate input", AAB, [0, 2], [("a", U8), ("c", U8)], [("b", U8)], None),
        ("duplicate input version 2", AAB, [0, 2], [("a", U8), ("c", U8)], [("b", U8)], [b"\x00", b"\x00", b"\x01"]),
        ("no output columns", AB, [], [("a", U8)], [("b", U8)], None)):
    for query_kind in (1, 2):
        run(f"Join {label}" + (" secondary" if query_kind == 2 else ""), "Join", join(nodes, list(range(len(nodes))), outputs, sides),
            [("a", U8), ("b", U8)] if outputs else [], [("ReadNothing", b"", left), ("ReadNothing", b"", right)],
            0 if sides is None else 2, query_kind)

# The outputs of a `Join` step must be computed from its actions after the join, and a join kind without a condition
# must have no keys and must not be `ASOF`, also in a plan of a secondary query.
def run_join(label, query_kind=1, sides=None, outputs=(0, 1), nodes=AB, columns=(("a", U8), ("b", U8)), a_type=U8, **kwargs):
    run(f"Join {label}" + (" secondary" if query_kind == 2 else ""), "Join", join(nodes, [0, 1], list(outputs), sides, **kwargs),
        columns if outputs else [], [("ReadNothing", b"", [("a", a_type)]), ("ReadNothing", b"", [("b", U8)])],
        0 if sides is None else 2, query_kind)
run_join("Comma well-formed", kind=COMMA)
run_join("Paste well-formed", kind=PASTE, strictness=ALL)   # `PasteJoin` runs only `ALL`
for query_kind in (1, 2):
    for version, sides in (("", None), (" version 2", [b"\x00", b"\x01"])):
        for after in ([], [0], [0, 0]):
            run_join(f"actions after join [{', '.join('ab'[i] for i in after)}]{version}", query_kind, sides, after=after)
    for name, kind in (("Cross", CROSS), ("Comma", COMMA), ("Paste", PASTE)):
        run_join(f"{name} ASOF", query_kind, kind=kind, strictness=ASOF)
        run_join(f"{name} with keys", query_kind, kind=kind, keys=[0])

# A join returns only what is computed from one side. An output of an optimized step may read both, an action after the join may not.
def func(name, type_, *args):
    # A `FUNCTION` node whose arguments are the columns `args` of `AB`.
    return (b"\x04" + sb(f"{name}({', '.join('ab'[i] for i in args)})") + type_ + vu(len(args)) + b"".join(map(vu, args))
            + b"\x00" + sb(name))
BOTH_SIDES = dict(nodes=AB + [func("equals", U8, 0, 1)], outputs=[2], columns=[("equals(a, b)", U8)], strictness=ALL)
ONE_SIDE = dict(nodes=AB + [func("equals", U8, 0, 0)], outputs=[2], columns=[("equals(a, a)", U8)], strictness=ALL)
CHANGED_TYPE = dict(nodes=AB + [func("toNullable", NULLABLE + U8, 0)], outputs=[2, 1],
                    columns=[("toNullable(a)", NULLABLE + U8), ("b", U8)], strictness=ALL)
REPEATED = CHANGED_TYPE | dict(outputs=[2, 0], columns=[("toNullable(a)", NULLABLE + U8), ("a", U8)])
ARRAY_JOIN = dict(nodes=[inp("a", ARRAY + U8), inp("b", U8), b"\x03" + sb("arrayJoin(a)") + U8 + vu(1) + vu(0) + b"\x00"],
                  outputs=[2, 1], columns=[("arrayJoin(a)", U8), ("b", U8)], a_type=ARRAY + U8, strictness=ALL)
run_join("output of both sides", after=[0, 1], optimized=True, **BOTH_SIDES)
run_join("output with a changed type not optimized", **CHANGED_TYPE)
for query_kind in (1, 2):
    run_join("output of both sides not optimized", query_kind, after=[0, 1], **BOTH_SIDES)
    run_join("output expression of one side not optimized", query_kind, after=[0, 1], **ONE_SIDE)
    run_join("input and its changed type not optimized", query_kind, **REPEATED)
    run_join("arrayJoin output not optimized", query_kind, **ARRAY_JOIN)
    run_join("actions after join of both sides", query_kind, after=[2], **BOTH_SIDES)
    run_join("actions after join of both sides optimized", query_kind, after=[2], optimized=True, **BOTH_SIDES)

# A join with a condition must have a strictness, and only a `LEFT` or a `RIGHT` join is `SEMI` or `ANTI`.
WITH_KEY = dict(nodes=AB + [func("equals", U8, 0, 1)], keys=[2])
run_join("Inner ALL", kind=INNER, strictness=ALL)
run_join("Inner ALL with a key", kind=INNER, strictness=ALL, **WITH_KEY)
run_join("Left SEMI optimized", kind=LEFT, strictness=SEMI, optimized=True)
run_join("Right ANTI optimized", kind=RIGHT, strictness=ANTI, optimized=True)
for query_kind in (1, 2):
    for name, kind in (("Inner", INNER), ("Left", LEFT), ("Right", RIGHT), ("Full", FULL)):
        run_join(f"{name} UNSPECIFIED", query_kind, kind=kind)
        run_join(f"{name} UNSPECIFIED with a key", query_kind, kind=kind, **WITH_KEY)
    for name, kind in (("Inner", INNER), ("Full", FULL)):
        run_join(f"{name} SEMI optimized", query_kind, kind=kind, strictness=SEMI, optimized=True)
        run_join(f"{name} ANTI optimized", query_kind, kind=kind, strictness=ANTI, optimized=True)

# An input of the DAG has the type of its column, the n-th input of a name that of the n-th column of that name on its side.
def to_nullable(type_):
    return b"\x04" + sb("toNullable(dummy)") + NULLABLE + type_ + vu(1) + vu(0) + b"\x00" + sb("toNullable")
A8, A16, B8 = ("a", U8), ("a", U16), ("b", U8)
EQUAL_A = b"\x04" + sb("equals(a, a)") + U8 + vu(2) + vu(0) + vu(1) + b"\x00" + sb("equals")
for query_kind in (1, 2):
    secondary = " secondary" if query_kind == 2 else ""
    for version, sides in (("", None), (" version 2", [b"\x00", b"\x01"])):
        for label, type_ in (("the type", U8), ("another type than that", U16)):
            # The row of `system.one` makes the join execute `toNullable`.
            run(f"Join input of {label} of its column{version}{secondary}", "Join",
                join([inp("dummy", type_), inp(*B8), to_nullable(type_)], [0, 1], [2, 1], sides, kind=LEFT, strictness=ALL, optimized=True),
                [("toNullable(dummy)", NULLABLE + type_), B8],
                [("ReadFromSystemOne", b"", [("dummy", U8)]), ("ReadNothing", b"", [B8])], 0 if sides is None else 2, query_kind)
    for label, sides in (("", [b"\x00", b"\x01"]), (" with swapped sides", [b"\x01", b"\x00"])):
        run(f"Join inputs of one name{label}{secondary}", "Join",
            join([inp(*A8), inp(*A16), EQUAL_A], [0, 1], [0], sides, kind=INNER, strictness=ALL, keys=[2]), [A8],
            [("ReadNothing", b"", [A8]), ("ReadNothing", b"", [A16])], 2, query_kind)
    # A join cannot return two columns of one name and different types, so in the right order they are refused later.
    for label, left in (("", [A8, A16]), (" in another order", [A16, A8])):
        run(f"Join inputs of one name and side{label}{secondary}", "Join", join([inp(*A8), inp(*A16), inp(*B8)], [0, 1, 2], [2]), [B8],
            [("ReadNothing", b"", left), ("ReadNothing", b"", [B8])], 0, query_kind)
run_join("output listed twice not optimized", outputs=[0, 0, 1], columns=[A8, A8, B8])

# An `ALIAS` after the join returns its argument only while an output reads the alias.
ALIAS_C = b"\x02" + sb("c") + U8 + vu(1) + vu(0) + b"\x00"   # the first node `AS c`
C8 = ("c", U8)
UNDER_ALIAS = dict(nodes=AB + [ALIAS_C], after=[2, 1], kind=INNER, strictness=ALL, optimized=True)
for query_kind in (1, 2):
    run_join("output under an unused alias", query_kind, **UNDER_ALIAS)
    run_join("output under an alias in the outputs", query_kind, outputs=[2, 0, 1], columns=[C8, A8, B8], **UNDER_ALIAS)

# The root step of a plan, and of the plan of a set from a subquery, must have an output, unlike `GatherSend`.
SET_HASH = bytes(range(16))
def node(step, columns, payload, *children):
    return vu(len(children)) + b"".join(children) + sb(step) + vu(0) + sb("") + header(columns) + vu(0) + payload

def body(root, sets):
    return vu(0) + b"\x00" + root + sets   # max_threads, concurrency, the steps, the sets

def subquery_set(root):
    return vu(1) + SET_HASH + vu(3) + body(root, vu(0))   # one set, a `SubqueryPlan` record

READ_A = node("ReadNothing", [("a", U8)], b"")
READ_B = node("ReadNothing", [("b", U8)], b"")
SET = b"\x01" + sb("__set") + b"\x21" + vu(0) + b"\x03" + b"\x00" + SET_HASH   # a `COLUMN` node, a constant `Set`
EXPRESSION = node("Expression", [("a", U8)], dag([inp("a", U8), SET], [0], [0]), READ_A)

# The step above a join may read only one of its outputs, and the join still returns what that one is computed from.
D8, NULLABLE_D8 = ("dummy", U8), ("toNullable(dummy)", NULLABLE + U8)
for query_kind in (1, 2):
    for label, nodes, outputs, after, columns, read in (
            ("a changed type of another output", [to_nullable(U8)], [0, 2, 1], [0, 1], [D8, NULLABLE_D8, B8], 1),
            ("the argument of an alias", [ALIAS_C], [2, 0, 1], [2, 1], [C8, D8, B8], 1),
            ("an output listed twice", [], [0, 1, 0], [0, 1], [D8, B8, D8], 2)):
        payload = join([inp(*D8), inp(*B8)] + nodes, [0, 1], outputs, after=after, kind=LEFT, strictness=ALL, optimized=True)
        root = node("Expression", [columns[read]], dag([inp(*column) for column in columns], [0, 1, 2], [read]),
                    node("Join", columns, payload, node("ReadFromSystemOne", [D8], b""), READ_B))
        send(f"Join under a step that reads {label}" + (" secondary" if query_kind == 2 else ""), vu(VERSION) + body(root, vu(0)), query_kind)

def gather(child):
    return node("GatherSend", [], sb("x") + vu(0), child)
for label, root, sets in (
        ("Set from a subquery", EXPRESSION, subquery_set(READ_B)),
        ("GatherSend over a set from a subquery", gather(EXPRESSION), subquery_set(READ_B)),
        ("Set from a subquery with GatherSend", EXPRESSION, subquery_set(gather(READ_B))),
        ("GatherSend without sets", gather(READ_A), vu(0))):
    send(label, vu(VERSION) + body(root, sets))
PYEOF

${CLICKHOUSE_CLIENT} --query "SELECT 'server alive', 1"
