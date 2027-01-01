#!/usr/bin/env bash
# Every list of a serialized query plan step starts with the number of its elements. Each case declares a huge number
# and makes the first element malformed: the reader has to refuse that element instead of allocating the declared
# number of elements first. The lists read with `readVectorBinary` are capped, so they declare fewer elements and are
# checked by the memory of the query. A plan reaches the server only in a `QueryPlan` packet, hence the raw client.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

export QUERY_ID_PREFIX="${CLICKHOUSE_DATABASE}_${RANDOM}${RANDOM}"

python3 - <<'PYEOF'
import os
import socket
E = os.environ.get
HOST, PORT = E("CLICKHOUSE_HOST", "127.0.0.1"), int(E("CLICKHOUSE_PORT_TCP", "9000"))
USER, PASSWORD = E("CLICKHOUSE_USER", "default"), E("CLICKHOUSE_PASSWORD", "")
DATABASE = E("CLICKHOUSE_DATABASE", "default")
QUERY_ID_PREFIX = E("QUERY_ID_PREFIX")
CLIENT = "query plan declared counts"
REVISION = 54482   # pinned, so the revision-gated fields of the handshake are fixed
VERSION = 21       # pinned, so the byte layout is fixed too
U8, U64 = b"\x01", b"\x04"   # BinaryTypeIndex
NUL = b"\x00"
MANY = 1 << 62
CAPPED_MANY = 10000000   # under the cap of `readVectorBinary`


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

BAD_STRING = vu(1 << 40)           # a String longer than the limit
BAD_FIELD = b"\x10" + BAD_STRING   # a Field of the type String
BAD_TYPE = b"\xff"                 # not a BinaryTypeIndex
BAD_NODE = vu(1 << 40)             # not the id of a node of the actions DAG

def header(columns):
    return vu(len(columns)) + b"".join(sb(n) + t for n, t in columns)

STEP_VERSIONS = {"Aggregating": 1, "BuildRuntimeFilter": 1, "Distinct": 2, "ReadFromMergeTree": 1}

def node(step, payload, children=()):
    # The children are read before their parent: the number of children, the children, then the step with its
    # version, description, header and settings (an empty name ends them).
    out = vu(len(children)) + b"".join(children)
    return out + sb(step) + vu(STEP_VERSIONS.get(step, 0)) + sb("") + header([]) + vu(0) + payload

def read_nothing(columns):
    return vu(0) + sb("ReadNothing") + vu(0) + sb("") + header(columns) + vu(0)

def forge(label, step, payload, children=(), query_id=None):
    plan = vu(VERSION) + vu(0) + NUL + node(step, payload, [read_nothing(c) for c in children])   # version, max_threads, concurrency
    qid = query_id or os.urandom(16).hex()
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
                  + vu(13) + plan)
        packet = rv(f)
        if packet != 2:   # 2 == Protocol::Server::Exception
            print(label, "packet", packet)
            return
        code = int.from_bytes(f.read(4), "little")
        names = {117: "INCORRECT_DATA", 128: "TOO_LARGE_ARRAY_SIZE", 131: "TOO_LARGE_STRING_SIZE",
                 241: "MEMORY_LIMIT_EXCEEDED", 1001: "STD_EXCEPTION"}
        print(label, names.get(code, code))

X = [("x", U64)]
K = [("k", U64)]

forge("sort description", "Sorting", vu(MANY) + BAD_STRING, [X])

# `Aggregating`: flags, keys, grouping sets (flag 8), aggregates (name, arguments with types, function, parameters).
forge("aggregates", "Aggregating", NUL + vu(0) + vu(MANY) + BAD_STRING, [X])
forge("aggregate argument names", "Aggregating", NUL + vu(0) + vu(1) + sb("a") + vu(MANY) + BAD_STRING, [X])
forge("aggregate parameters", "Aggregating",
      NUL + vu(0) + vu(1) + sb("a") + vu(1) + sb("x") + U64 + sb("any") + vu(MANY) + BAD_FIELD, [X])
forge("aggregation keys", "Aggregating", NUL + vu(MANY) + BAD_STRING, [X])
forge("grouping set keys", "Aggregating", b"\x08" + vu(1) + sb("k") + vu(1) + vu(MANY) + BAD_STRING, [K])

# `Cube` and `Rollup`: flags, keys, aggregates without argument names (name, function, argument types, parameters).
forge("aggregates without arguments", "Cube", b"\x01" + vu(0) + vu(MANY) + BAD_STRING, [K])
forge("aggregate argument types", "Cube", b"\x01" + vu(0) + vu(1) + sb("a") + sb("sum") + vu(MANY) + BAD_TYPE, [K])
forge("aggregate parameters without arguments", "Cube",
      b"\x01" + vu(0) + vu(1) + sb("a") + sb("sum") + vu(1) + U64 + vu(MANY) + BAD_FIELD, [K])
forge("Cube keys", "Cube", b"\x01" + vu(MANY) + BAD_STRING, [K])
forge("Rollup keys", "Rollup", b"\x01" + vu(MANY) + BAD_STRING, [K])

# `MergingAggregated`: flags, keys, grouping sets (flag 4).
forge("merged keys", "MergingAggregated", NUL + vu(MANY) + BAD_STRING, [K])
forge("merged grouping set keys", "MergingAggregated", b"\x04" + vu(1) + sb("k") + vu(1) + vu(MANY) + BAD_STRING, [K])

# `Window`: flags, name, empty partition and order, the frame, the functions. The frame is the default one: flags
# (is_default, begin_preceding), RANGE, UNBOUNDED PRECEDING, CURRENT ROW, two offsets of 0.
WINDOW = NUL + sb("") + vu(0) + vu(0) + b"\x03\x02\x00\x01" + b"\x01\x00" * 2
forge("window functions", "Window", WINDOW + vu(MANY) + BAD_STRING, [X])
forge("window function arguments", "Window", WINDOW + vu(1) + sb("w") + vu(MANY) + BAD_STRING, [X])
forge("window function parameters", "Window", WINDOW + vu(1) + sb("w") + vu(1) + sb("x") + sb("any") + vu(MANY) + BAD_FIELD, [X])

# `ShuffleSend`: exchange, keys, number of buckets, hash cast types.
forge("shuffle keys", "ShuffleSend", sb("ex") + vu(MANY) + BAD_STRING, [X])
# The number itself is refused: there are no keys.
forge("shuffle hash cast types", "ShuffleSend", sb("ex") + vu(0) + vu(1) + vu(MANY) + BAD_STRING, [X])

# `Join`: flags, one actions DAG with the inputs `l` and `r`, the join operator (expression, residual filter, kind,
# strictness, locality), the actions after the join.
def input_node(name):   # INPUT, name, type, no children, no column
    return NUL + sb(name) + U64 + vu(0) + NUL
JOIN = NUL + vu(1) + vu(2) + input_node("l") + input_node("r") + vu(2) + vu(0) + vu(1) + vu(2) + vu(0) + vu(1)
forge("join expression", "Join", JOIN + vu(MANY) + BAD_NODE, [[("l", U64)], [("r", U64)]])
# An `INNER ALL` join: a join with a condition must have a strictness.
forge("actions after join", "Join", JOIN + vu(0) + vu(0) + NUL + b"\x03" + NUL + vu(MANY) + BAD_NODE, [[("l", U64)], [("r", U64)]])

forge("array join columns", "ArrayJoin", NUL + vu(MANY) + BAD_STRING, [X])
forge("distinct columns", "Distinct", vu(MANY) + BAD_STRING, [X])
forge("limit by columns", "LimitBy", NUL + vu(1) + vu(0) + vu(MANY) + BAD_STRING, [X])   # flags, length, offset
forge("negative limit by columns", "NegativeLimitBy", vu(1) + vu(0) + vu(MANY) + BAD_STRING, [X])

# `MergeRuntimeFilters`: filter name and type, input exchange, source buckets, fan-in, outputs (exchange, buckets).
MERGE = sb("rf") + U8 + sb("ex_in")
forge("runtime filter outputs", "MergeRuntimeFilters", MERGE + vu(1) + sb("0") + vu(1) + vu(MANY) + BAD_STRING)
forge("runtime filter source buckets", "MergeRuntimeFilters", MERGE + vu(CAPPED_MANY) + BAD_STRING,
      query_id=f"{QUERY_ID_PREFIX}_source_buckets")
forge("runtime filter destination buckets", "MergeRuntimeFilters",
      MERGE + vu(1) + sb("0") + vu(1) + vu(1) + sb("ex_out") + vu(CAPPED_MANY) + BAD_STRING,
      query_id=f"{QUERY_ID_PREFIX}_destination_buckets")
# `BuildRuntimeFilter`: filter column and type, filter name, polarity, a tree exchange and its source buckets.
forge("runtime filter tree source buckets", "BuildRuntimeFilter",
      sb("x") + U8 + sb("rf") + NUL + b"\x01" + sb("ex") + vu(CAPPED_MANY) + BAD_STRING, [[("x", U8)]],
      query_id=f"{QUERY_ID_PREFIX}_tree_source_buckets")

# The number itself is refused: a broadcast has one source shard.
forge("broadcast shard ids", "BroadcastReceive", sb("ex") + vu(MANY) + BAD_STRING)
forge("shuffle shard ids", "ShuffleReceive", sb("ex") + vu(MANY) + BAD_STRING)
forge("read columns", "ReadFromMergeTree", sb("db") + sb("t") + vu(MANY) + BAD_STRING)
PYEOF

# The lists read with `readVectorBinary` did not allocate their 10^7 elements (about 240 MB) before the first one.
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "
    SELECT replaceOne(query_id, '${QUERY_ID_PREFIX}_', '') AS list, memory_usage < 100000000
    FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'ExceptionBeforeStart'
        AND startsWith(query_id, '${QUERY_ID_PREFIX}_')
    ORDER BY list"

# The server has to be serving after each refusal.
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM numbers(5)"
