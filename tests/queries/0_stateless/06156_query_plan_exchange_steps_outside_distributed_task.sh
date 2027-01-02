#!/usr/bin/env bash
# A plan in a `QueryPlan` packet (native protocol packet 13, a query at stage `QueryPlan`, server setting
# `process_query_plan_packet`) can hold the exchange and runtime filter transport steps of a task of a
# distributed query plan. Their pipeline needs the exchanges and the parameters of that task, which a plan
# from a client does not have, so the query has to fail with INCORRECT_DATA and the server keeps serving.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_06156 (x UInt8) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t_06156 VALUES (1), (2), (3)"

python3 - <<'PYEOF'
import os
import socket
E = os.environ.get
HOST, PORT = E("CLICKHOUSE_HOST", "127.0.0.1"), int(E("CLICKHOUSE_PORT_TCP", "9000"))
USER, PASSWORD = E("CLICKHOUSE_USER", "default"), E("CLICKHOUSE_PASSWORD", "")
DATABASE = E("CLICKHOUSE_DATABASE", "default")
CLIENT = "query plan exchange steps outside distributed task"
REVISION = 54482   # pinned, so the revision-gated fields of the handshake are fixed
VERSION = 21       # at or above ..._WITH_RUNTIME_FILTER_EXCHANGES, pinned for a fixed byte layout
U8, NUL = b"\x01", b"\x00"   # the BinaryTypeIndex of UInt8; a zero flags byte

def vu(x):
    out = bytearray()
    while x > 0x7F:
        out.append((x & 0x7F) | 0x80); x >>= 7
    return bytes(out) + bytes([x])

def sb(s): return vu(len(s)) + s.encode()

def rv(f):
    x = shift = 0
    while True:
        c = f.read(1)[0]
        x, shift = x | (c & 0x7F) << shift, shift + 7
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

def header(columns): return vu(len(columns)) + b"".join(sb(n) + t for n, t in columns)
def vec(items): return vu(len(items)) + b"".join(sb(i) for i in items)
# Step settings, `BaseSettings::write`: name, flags, value as text; an empty name ends the list.
def st(**kv): return b"".join(sb(k) + NUL + sb(str(v)) for k, v in kv.items()) + sb("")

def skip_block(f):
    # A block of the server: the external table name, the numbered fields of the block info, then the
    # columns in the `Native` format. Returns the number of rows.
    f.read(rv(f))
    while field := rv(f):   # is_overflows, bucket_num, out_of_order_buckets
        f.read(1 if field == 1 else 4 if field == 2 else 4 * rv(f))
    columns, rows = rv(f), rv(f)
    for _ in range(columns):
        f.read(rv(f))                           # column name
        type_ = f.read(rv(f)).decode().split("(")[0]
        f.read(1)                               # no custom serialization
        if type_ == "String":
            for _ in range(rows):
                f.read(rv(f))
        elif rows:
            f.read(rows * {"UInt8": 1, "Int8": 1, "Enum8": 1, "UInt32": 4, "DateTime": 4, "UInt64": 8, "Int64": 8}[type_])
    return rows

def last_packet(f):
    # Skips the packets of a running query up to `Exception` or `EndOfStream`, counting the rows of the data.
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

def node(step, payload, columns=(), children=(), settings=st(), version=0):
    # A step after its children: their count, the children, the step name, its version, description,
    # output header, settings and the step itself.
    return (vu(len(children)) + b"".join(children) + sb(step) + vu(version) + sb("") + header(columns)
            + settings + payload)

SENT = []

def run(label, root, settings=st(), refusal=""):
    # The plan, then the empty block that ends the external tables of the query, so that the server builds
    # the pipeline of the plan and runs it. The message of an exception is printed if it does not contain `refusal`.
    SENT.append((label, root))
    plan = vu(VERSION) + vu(0) + NUL + root + vu(0)   # version, max_threads, concurrency, the steps, no sets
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
                  + vu(1) + sb(qid) + info + settings + sb("") + sb("")
                  + vu(7) + NUL + sb("SELECT 1") + sb("")   # 7 == QueryProcessingStage::QueryPlan
                  + vu(13) + plan
                  + vu(2) + sb("") + b"\x01\x00\x02\xff\xff\xff\xff\x00" + vu(0) + vu(0))   # Data, an empty block
        packet, rows = last_packet(f)
        if packet == 5:     # EndOfStream
            print(label, "executed", rows)
        elif packet == 2:   # Exception
            code = int.from_bytes(f.read(4), "little")
            _, message = [f.read(rv(f)).decode() for _ in range(2)]   # the name of the exception, its message
            print(label, {117: "INCORRECT_DATA"}.get(code, code), *([] if refusal in message else [message]))
        else:
            print(label, "unexpected packet", packet)

ONE = node("ReadFromSystemOne", b"", [("dummy", U8)])
# A transported runtime filter geometry that `RuntimeFilterGeometry::validateTransported` accepts.
GEOMETRY = st(join_runtime_filter_exact_bytes_limit=512 * 1024)

run("ReadFromSystemOne", ONE)
# Exchange id, number of buckets, no sort description.
run("GatherReceive", node("GatherReceive", sb("ex") + vu(1) + vu(0), [("x", U8)]))
# Exchange id, source shards.
run("BroadcastReceive", node("BroadcastReceive", sb("ex") + vec(["0"]), [("x", U8)]))
run("ShuffleReceive", node("ShuffleReceive", sb("ex") + vec(["0"]), [("x", U8)]))
# Exchange id, no sort description.
run("GatherSend", node("GatherSend", sb("ex") + vu(0), children=[ONE]))
# Exchange id, number of buckets.
run("BroadcastSend", node("BroadcastSend", sb("ex") + vu(1), children=[ONE]))
# Exchange id, no keys, number of buckets, no hash cast types.
run("ShuffleSend", node("ShuffleSend", sb("ex") + vu(0) + vu(1) + vu(0), children=[ONE]))
# Filter name and column type, input exchange id, source buckets, fan-in, one output to the parent merge task.
run("MergeRuntimeFilters", node("MergeRuntimeFilters", sb("f") + U8 + sb("in") + vec(["0"]) + vu(1)
                                + vu(1) + sb("out") + vec([]), settings=GEOMETRY))
# Step version 1: filter column, its type, filter name, polarity, a tree exchange (exchange id, source buckets,
# fan-in) and the rendezvous key.
run("BuildRuntimeFilter", node("BuildRuntimeFilter", sb("dummy") + U8 + sb("f") + b"\x01" + b"\x01" + sb("ex")
                               + vec(["0"]) + vu(1) + sb("k"), [("dummy", U8)], [ONE], GEOMETRY, version=1))

# The same plans with `make_distributed_plan`, which sends the plan to a stateless worker as a task. Without the
# fallback, a plan that the decision declines would give `SUPPORT_IS_DISABLED`. The rows below run without the
# parallel replicas that the parallel replicas jobs of CI turn on in the profile.
NO_PR = dict(enable_parallel_replicas=0, automatic_parallel_replicas_mode=0)
for label, root in SENT[1:]:
    run("make_distributed_plan " + label, root,
        st(make_distributed_plan=1, distributed_plan_fallback_to_local_execution=0, **NO_PR))
run("make_distributed_plan with fallback GatherReceive", SENT[1][1],
    st(make_distributed_plan=1, distributed_plan_fallback_to_local_execution=1, **NO_PR))

# Step version 1: database, table, the column, max_block_size, num_streams, no flags, the number of buckets, no
# read in order, and the task parameter of a bucketed read.
def read(buckets):
    return node("ReadFromMergeTree", sb(DATABASE) + sb("t_06156") + vec(["x"]) + vu(65536) + vu(1) + NUL
                + vu(buckets) + vu(0) + (sb("p") if buckets else b""), [("x", U8)], version=1)

run("ReadFromMergeTree", read(0), st(make_distributed_plan=0, **NO_PR))
run("make_distributed_plan bucketed ReadFromMergeTree", read(2),
    st(make_distributed_plan=1, distributed_plan_fallback_to_local_execution=0, **NO_PR))

# Exchange steps with impossible counts are refused while the plan is read. The message tells this refusal from the
# refusal of the rows above, which has the same code.
run("ShuffleSend without buckets", node("ShuffleSend", sb("ex") + vu(0) + vu(0) + vu(0), children=[ONE]),
    refusal="ShuffleSendStep must have at least one bucket")
run("BroadcastSend without buckets", node("BroadcastSend", sb("ex") + vu(0), children=[ONE]),
    refusal="BroadcastSendStep must have at least one bucket")
run("ShuffleSend with a type and no key", node("ShuffleSend", sb("ex") + vu(0) + vu(1) + vu(1) + sb("UInt8"), children=[ONE]),
    refusal="ShuffleSendStep has 1 hash cast types for 0 keys")
run("ShuffleSend with two keys and one type",
    node("ShuffleSend", sb("ex") + vec(["dummy", "dummy"]) + vu(1) + vu(1) + sb("UInt8"), children=[ONE]),
    refusal="ShuffleSendStep has 1 hash cast types for 2 keys")
run("BroadcastReceive without a source shard", node("BroadcastReceive", sb("ex") + vec([]), [("x", U8)]),
    refusal="BroadcastReceiveStep must have one source shard, got 0")
run("BroadcastReceive with two source shards", node("BroadcastReceive", sb("ex") + vec(["0", "1"]), [("x", U8)]),
    refusal="BroadcastReceiveStep must have one source shard, got 2")
run("GatherReceive without buckets", node("GatherReceive", sb("ex") + vu(0) + vu(0), [("x", U8)]),
    refusal="GatherReceiveStep must have at least one bucket")
run("ShuffleReceive without a source shard", node("ShuffleReceive", sb("ex") + vec([]), [("x", U8)]),
    refusal="ShuffleReceiveStep must have at least one source shard")
PYEOF

# The server has to be serving after each refusal.
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM numbers(5)"
${CLICKHOUSE_CLIENT} --query "DROP TABLE t_06156"
