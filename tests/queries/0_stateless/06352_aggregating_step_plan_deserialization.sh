#!/usr/bin/env bash
# The rejection paths of `AggregatingStep::deserialize`, lines 1571-1706 of
# src/Processors/QueryPlan/AggregatingStep.cpp. By the in-source contract there: the step aggregates
# exactly one input stream; a merge-only step merges the states of an aggregate projection, which
# `canUseProjection` never combines with grouping sets; and the `GROUP BY` top-K parameters rank the
# leading key columns, so `k` is in `(0, TopKParams::max_k]` (100000, src/Interpreters/Aggregator.h),
# `key_columns` in `(0, keys]`, one direction pair per ranked key column, each direction `1` or `-1`.
# Such a plan has to be refused with INCORRECT_DATA rather than build a step whose heap reads
# directions it does not have. A plan reaches the server only in a `QueryPlan` packet (packet 13 of
# the native protocol, a query at stage `QueryPlan`, server setting `process_query_plan_packet`), so
# the client is a raw protocol one as in 06135_merge_runtime_filters_plan_deserialization.sh. The
# step version is 1, the only one `registerAggregatingStep` reads.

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
CLIENT = "aggregating step plan deserialization"
REVISION = 54482   # pinned, so the revision-gated fields of the handshake are fixed
VERSION = 21       # the lowest supported plan version, pinned for a fixed byte layout
U8, NUL = b"\x01", b"\x00"   # the BinaryTypeIndex of the key column type; a false boolean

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
# Step settings, `BaseSettings::write`: name, flags, value as text; an empty name ends the list.
def st(**kv): return b"".join(sb(k) + NUL + sb(str(v)) for k, v in kv.items()) + sb("")
# The plan setting the deserialized `Aggregator::Params` reads at this version, pinned at its default.
SETTINGS = st(min_bytes_before_external_group_by=0)

def agg(flags=0, keys=("x",), grouping_sets=None, top_k=None):
    # `AggregatingStep::serialize`: the flags (here only 8=grouping sets and 128=merge only), the
    # keys, the grouping sets, the aggregate functions, and the top-K parameters.
    out = bytes([flags]) + vu(len(keys)) + b"".join(sb(key) for key in keys)
    if grouping_sets is not None:   # per set, only its used keys are on the wire
        out += vu(len(grouping_sets)) + b"".join(
            vu(len(gs)) + b"".join(sb(key) for key in gs) for gs in grouping_sets)
    out += vu(0)   # no aggregate functions, so the deserialized layout checks all pass
    if top_k is None:
        return out + NUL
    k, key_columns, directions = top_k
    out += b"\x01" + vu(k) + vu(key_columns) + vu(65536) + vu(len(directions))
    return out + b"".join(bytes([d & 0xFF, n & 0xFF]) for d, n in directions)

def forge(label, payload, step="Aggregating", step_version=1, children=((("x", U8),),), out_columns=()):
    plan = vu(VERSION) + vu(0) + NUL + vu(len(children))   # version, max_threads, concurrency
    for columns in children:   # one `ReadNothing` child per header, read before its parent
        plan += vu(0) + sb("ReadNothing") + vu(0) + sb("") + header(columns) + vu(0)
    plan += sb(step) + vu(step_version) + sb("") + header(out_columns)   # name, version, description
    plan += SETTINGS + payload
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
                  + vu(13) + plan)
        if rv(f) != 2:   # 2 == Protocol::Server::Exception
            print(label, "accepted")
            return
        code = int.from_bytes(f.read(4), "little")
        print(label, {117: "INCORRECT_DATA"}.get(code, code))

# One stream per child: the payload of the two-stream plan is never read, the count is refused first.
forge("two input streams", b"", children=((("x", U8),), (("x", U8),)))
forge("merge-only aggregation with grouping sets", agg(flags=128 | 8, grouping_sets=(("x",),)))
# A ranked key column needs one direction pair, and both directions of a pair have to be an order.
forge("top-K k over the maximum", agg(top_k=(100001, 1, ((1, 1),))))
forge("top-K without key columns", agg(top_k=(10, 0, ())))
forge("top-K direction count mismatch", agg(top_k=(10, 1, ((1, 1), (1, 1)))))
forge("top-K sort direction zero", agg(top_k=(10, 1, ((0, 1),))))
forge("top-K nulls direction zero", agg(top_k=(10, 1, ((1, 0),))))
# The control: a well-formed `Aggregating` root would need a real pipeline to make a result.
forge("plan without the step", vu(0), "ReadNothing", 0, (), (("x", U8),))
PYEOF

# The server has to be serving after each refusal.
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM numbers(5)"
