#!/usr/bin/env bash
# `BuildRuntimeFilterStep::deserialize` (src/Processors/QueryPlan/BuildRuntimeFilterStep.cpp:459) accepts a step only
# with exactly one input stream, a tree-exchange flag of 0 or 1, a non-empty exchange id, a non-empty bucket list and a
# non-zero fan-in whenever that flag is set, and a rendezvous key exactly when the step has filter exchanges, while
# `serialize` (448) always writes those consistently. Each violation must answer `INCORRECT_DATA`; a valid local build
# and a valid transported one are accepted. Only a hand-written `QueryPlan` packet (13) of a query at the `QueryPlan`
# stage reaches the checks, and only with `process_query_plan_packet` (tests/config/config.d/*.xml). Surface of
# 05775_query_plan_step_missing_inputs.sh: protocol pinned to revision 54482, `BuildRuntimeFilter` at version 1 (622).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

python3 - <<'PYEOF'
import os, socket, uuid
HOST = os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
PORT = int(os.environ.get("CLICKHOUSE_PORT_TCP", "9000"))
USER = os.environ.get("CLICKHOUSE_USER", "default")
PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "")
DATABASE = os.environ.get("CLICKHOUSE_DATABASE", "default")
CLIENT = "build runtime filter deserialize test"
REVISION = 54482

def vu(x):  # varuint
    out = bytearray()
    while True:
        byte = x & 0x7F; x >>= 7; out.append(byte | 0x80 if x else byte)
        if not x: return bytes(out)
def sb(s):  # string prefixed with its length
    b = s.encode() if isinstance(s, str) else s; return vu(len(b)) + b
def rd(s, n=1):  # exactly n bytes
    res = bytearray()
    while n:
        if not (cur := s.recv(n)): raise EOFError("the server closed the connection")
        n -= len(cur); res += cur
    return bytes(res)
def rvu(s):
    x = 0
    for i in range(9):
        byte = rd(s)[0]; x |= (byte & 0x7F) << (7 * i)
        if not byte & 0x80: break
    return x

def rs(s): return rd(s, rvu(s)).decode()  # string

def handshake(s):  # Hello and addendum; returns the plan serialization version of the server
    s.sendall(vu(0) + sb(CLIENT) + vu(24) + vu(9) + vu(REVISION) + sb(DATABASE) + sb(USER) + sb(PASSWORD))
    assert rvu(s) == 0  # Hello
    rs(s)  # server name
    for _ in range(4): rvu(s)  # major, minor, revision, parallel replicas protocol version
    rs(s); rs(s); rvu(s)  # timezone, display name, version patch
    rs(s); rs(s)  # proto_send and proto_recv chunked
    for _ in range(rvu(s)): rs(s); rs(s)  # password complexity rules
    rd(s, 8)  # nonce
    while rs(s): rvu(s); rs(s)  # server settings
    plan_version = rvu(s); rvu(s)  # query plan serialization version, cluster function protocol version
    s.sendall(sb("") + sb("notchunked") + sb("notchunked") + vu(0))  # addendum
    return plan_version

def send_query(s, stage):
    qid = uuid.uuid4().hex
    # ClientInfo: INITIAL_QUERY, user, query id, address, start time, TCP interface, os user, hostname, client name and
    # version, quota key, distributed depth, no opentelemetry, 5 replica and script counters, no JWT.
    info = (bytes([1]) + sb(USER) + sb(qid) + sb("127.0.0.1:9000") + bytes(8) + bytes([1]) + sb("os_user")
            + sb("client_hostname") + sb(CLIENT) + vu(24) + vu(9) + vu(REVISION) + sb("") + vu(0) + vu(1)
            + bytes([0]) + vu(0) * 5 + bytes([0]))
    s.sendall(vu(1) + sb(qid) + info + sb("send_profile_events") + vu(1) + sb("0") + sb("")  # settings, end marker
              + sb("") + sb("")  # interserver granted roles, interserver secret
              + vu(stage) + bytes([0]) + sb("SELECT k") + sb(""))  # stage, no compression, query, no params

HEADER = vu(1) + sb("k") + b"\x01"  # one column `k` of type UInt8 (BinaryTypeIndex, DataTypesBinaryEncoding.h)
# `Data` with an empty block ends the external tables, which an accepted plan waits for: block info, 0 columns, 0 rows.
EMPTY_DATA = vu(2) + sb("") + vu(1) + b"\x00" + vu(2) + b"\xff\xff\xff\xff" + vu(3) + vu(0) + vu(0) + vu(0) + vu(0)

# The step settings carry the filter geometry, checked by `validateTransported` after the checks under test and only
# for a step with exchanges. At its defaults (`join_runtime_filter_exact_bytes_limit` 0, below the bloom size) that
# check answers `INCORRECT_DATA` for every exchange case by itself and hides the check under test; in bounds it accepts.
GEOMETRY = b"".join(sb(n) + vu(0) + sb(v) for n, v in [("join_runtime_bloom_filter_bytes", "524288"),
    ("join_runtime_filter_exact_bytes_limit", "524288"), ("join_runtime_bloom_filter_hash_functions", "3")]) + sb("")
def node(plan_version, name, step_version, payload, children=(), settings=vu(0)):
    body = vu(len(children)) + b"".join(children) + sb(name)
    if plan_version >= 19: body += vu(step_version)  # a step carries its own version since plan version 19
    return body + sb("") + HEADER + settings + payload  # description, output header, settings, step payload
def packet(plan_version, payload, num_children, under_unknown_root=False):
    body = vu(plan_version)  # then the plan format (Binary) since version 23, max_threads and concurrency since 11
    body += (vu(0) if plan_version >= 23 else b"") + (vu(0) + bytes([0]) if plan_version >= 11 else b"")
    kids = [node(plan_version, "ReadNothing", 0, b"") for _ in range(num_children)]
    tree = node(plan_version, "BuildRuntimeFilter", 1, payload, kids, GEOMETRY)
    # A plan is read child first (Serialization.cpp:288), so an unknown root step answers `UNKNOWN_IDENTIFIER`
    # (QueryPlanStepRegistry.cpp:50) only once its child was built: that proves the child got past every check of
    # `deserialize`, including `validateTransported`, and it stops before the step builds a pipeline.
    if under_unknown_root: tree = vu(1) + tree + sb("NoSuchStep") + (vu(0) if plan_version >= 19 else b"")
    # 13 = Client::QueryPlan; the trailing varuint is the count of the plan's serialized sets, of which it has none.
    return vu(13) + body + tree + vu(0)
def send(payload, num_children, under_unknown_root=False):  # sends one packet, names the first answer of the server
    with socket.create_connection((HOST, PORT), 60) as s:
        plan_version = handshake(s)
        send_query(s, 7)  # 7 = QueryProcessingStage::QueryPlan: the server then waits for the plan packet
        s.sendall(packet(plan_version, payload, num_children, under_unknown_root) + EMPTY_DATA)
        if rvu(s) != 2: return "accepted"  # not an Exception: the plan was taken and the query is answering
        return {117: "INCORRECT_DATA", 47: "UNKNOWN_IDENTIFIER"}.get(int.from_bytes(rd(s, 4), "little"), "other code")
PREFIX = sb("k") + b"\x01" + sb("f") + b"\x00"  # filter column name, its type, filter name, polarity flag
EXCHANGE = sb("e") + vu(1) + sb("b") + vu(1)  # exchange id, one source bucket, fan-in 1
# Each malformed case differs from an accepted one only in the field its check reads, so its answer comes from no other.
for case, payload, children, *root in [
        ("no input stream", PREFIX + b"\x01" + EXCHANGE + sb("r"), 0),
        ("tree exchange flag 2", PREFIX + b"\x02" + EXCHANGE + sb("r"), 1),
        ("empty exchange id", PREFIX + b"\x01" + sb("") + vu(1) + sb("b") + vu(1) + sb("r"), 1),
        ("no source bucket", PREFIX + b"\x01" + sb("e") + vu(0) + vu(1) + sb("r"), 1),
        ("fan-in 0", PREFIX + b"\x01" + sb("e") + vu(1) + sb("b") + vu(0) + sb("r"), 1),
        ("key without exchanges", PREFIX + b"\x00" + sb("r"), 1),
        ("exchanges without key", PREFIX + b"\x01" + EXCHANGE + sb(""), 1),
        ("local build without key", PREFIX + b"\x00" + sb(""), 1),
        ("valid exchange with key", PREFIX + b"\x01" + EXCHANGE + sb("r"), 1, True)]:
    print(case, send(payload, children, bool(root)))
PYEOF

# The server must still answer after it refused the malformed packets.
${CLICKHOUSE_CLIENT} --query "SELECT 'still serving', count() FROM system.one"
