#!/usr/bin/env bash
# The rejection paths of `MergeRuntimeFiltersStep::deserialize`, lines 181-211 of
# src/Processors/QueryPlan/MergeRuntimeFiltersStep.cpp: by the class comment in
# MergeRuntimeFiltersStep.h and by `inputStreams`/`outputStreams`, the sole step of a runtime filter
# merge fragment has no input stream, reads one exchange with a non-empty source bucket list and a
# non-zero fan-in, and names an exchange in every output, at most one of them without destination
# buckets (its parent merge task). A plan that breaks that contract has to be refused with
# INCORRECT_DATA rather than build a step that reads from nothing or writes one destination stream
# twice. A plan reaches the server only in a `QueryPlan` packet (native protocol packet 13, a query
# at stage `QueryPlan`, server setting `process_query_plan_packet`), so the client is a raw protocol
# one as in 05575_filling_step_plan_deserialization.sh. Every plan pins the three settings of the
# transported filter geometry at accepted values, so that the later
# `RuntimeFilterGeometry::validateTransported` cannot reject these plans as well and mask the check
# each of them targets; the case that raises the exact bytes limit over the maximum keeps the
# topology well-formed and takes that separate path. The root of the accepted plan is a `ReadNothing`
# step, because a well-formed `MergeRuntimeFilters` root would go on to need the `bucket_id` plan
# parameter and live exchanges to build a pipeline, which is no stable user-visible result.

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
CLIENT = "merge runtime filters plan deserialization"
REVISION = 54482   # pinned, so the revision-gated fields of the handshake are fixed
VERSION = 21       # at or above ..._WITH_RUNTIME_FILTER_EXCHANGES, pinned for a fixed byte layout
U8, NUL = b"\x01", b"\x00"   # the BinaryTypeIndex of the filter column type; a zero flags byte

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

# What `RuntimeFilterGeometry::validateTransported` accepts: bloom bytes in (0, 16 MiB], hash
# functions in (0, 10], exact bytes limit between the bloom size and 16 MiB.
GEOMETRY = dict(join_runtime_bloom_filter_bytes=512 * 1024, join_runtime_bloom_filter_hash_functions=3,
                join_runtime_filter_exact_bytes_limit=512 * 1024)

def merge(input_id="ex_in", sources=("0",), fan_in=1, outputs=(("ex_out", ("0",)),)):
    # `MergeRuntimeFiltersStep::serialize`: filter name, filter column type, input exchange id, source
    # buckets, fan-in, then an exchange id and a destination bucket list per output.
    return (sb("rf") + U8 + sb(input_id) + vec(sources) + vu(fan_in) + vu(len(outputs))
            + b"".join(sb(exchange_id) + vec(buckets) for exchange_id, buckets in outputs))

def forge(label, payload, step="MergeRuntimeFilters", children=(), out_columns=(), settings=None):
    plan = vu(VERSION) + vu(0) + NUL + vu(len(children))   # version, max_threads, concurrency
    for columns in children:   # one `ReadNothing` child per header, read before its parent
        plan += vu(0) + sb("ReadNothing") + vu(0) + sb("") + header(columns) + vu(0)
    plan += sb(step) + vu(0) + sb("") + header(out_columns)   # step name, version, description, header
    plan += (st(**GEOMETRY) if settings is None else settings) + payload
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

forge("input stream", merge(), children=[(("x", U8),)])
forge("output without an exchange id", merge(outputs=[("", ("0",))]))
forge("two parent outputs", merge(outputs=[("ex_a", ()), ("ex_b", ())]))
forge("no input exchange id", merge(input_id=""))
forge("no source buckets", merge(sources=()))
forge("zero fan-in", merge(fan_in=0))
forge("no outputs", merge(outputs=()))
# Well-formed topology, exact bytes limit over MAX_RUNTIME_BLOOM_FILTER_BYTES: the geometry check.
forge("geometry out of bounds", merge(), settings=st(**dict(GEOMETRY, join_runtime_filter_exact_bytes_limit=1 << 25)))
forge("plan without the step", vu(0), "ReadNothing", out_columns=(("x", U8),), settings=st())   # no sets
PYEOF

# The server has to be serving after each refusal.
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM numbers(5)"
