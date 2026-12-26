#!/usr/bin/env bash
# Tags: no-fasttest, use-rocksdb, no-random-detach
# Tag no-fasttest: the fast test build has no Arrow Flight (ENABLE_LIBRARIES=0)
# Tag no-random-detach: the tables are created and truncated concurrently from Python threads, and a random reattach makes them disappear

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table read by a PollFlightInfo query can be truncated while the query finishes, fails or is cancelled.
python3 - "${CLICKHOUSE_HOST:-localhost}" "${CLICKHOUSE_PORT_ARROWFLIGHT:-9090}" "$CLICKHOUSE_DATABASE" <<'EOF'
import base64
import os
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

import grpc
from pyarrow import flight

host, port, database = sys.argv[1], sys.argv[2], sys.argv[3]
ROUNDS = 10

auth = "Basic " + base64.b64encode(b"default:").decode()
channel = grpc.insecure_channel(f"{host}:{port}")
poll_rpc = channel.unary_unary(
    "/arrow.flight.protocol.FlightService/PollFlightInfo",
    request_serializer=lambda x: x,
    response_deserializer=lambda x: x,
)
client = flight.FlightClient(f"grpc://{host}:{port}")
options = flight.FlightCallOptions(headers=[(b"authorization", auth.encode())], timeout=60)


class Died(Exception):
    pass


def varint(n):
    out = b""
    while n > 0x7F:
        out += bytes([(n & 0x7F) | 0x80])
        n >>= 7
    return out + bytes([n])


def fields(buf):
    """A protobuf wire reader: {field number: [values]}."""
    res = {}
    i = 0

    def read_varint():
        nonlocal i
        val = shift = 0
        while True:
            b = buf[i]
            i += 1
            val |= (b & 0x7F) << shift
            if not b & 0x80:
                return val
            shift += 7

    while i < len(buf):
        key = read_varint()
        wire_type = key & 7
        if wire_type == 0:
            val = read_varint()
        elif wire_type == 2:
            n = read_varint()
            val = buf[i : i + n]
            i += n
        else:
            size = 8 if wire_type == 1 else 4
            val = buf[i : i + size]
            i += size
        res.setdefault(key >> 3, []).append(val)
    return res


def poll(request):
    """Returns the FlightInfo and the next FlightDescriptor (None on the final poll) of a PollInfo."""
    try:
        res = fields(poll_rpc(request, metadata=[("authorization", auth)], timeout=60))
    except grpc.RpcError as e:
        if e.code() == grpc.StatusCode.UNAVAILABLE:
            raise Died(e.details())
        raise
    return res[1][0], res.get(2, [None])[0]


def http(query, query_id=None):
    url = os.environ["CLICKHOUSE_URL"] + (f"&query_id={query_id}" if query_id else "")
    try:
        with urllib.request.urlopen(url, data=query.encode(), timeout=120) as r:
            return r.read().decode()
    except urllib.error.HTTPError as e:
        raise RuntimeError(e.read().decode())
    except (urllib.error.URLError, ConnectionError) as e:
        raise Died(e)


def round_trip(mode, table):
    http(f"INSERT INTO {table} SELECT number, toString(number) FROM numbers(2)")
    columns = "k, v, throwIf(rowNumberInAllBlocks() = 1)" if mode == "exception" else "k, v"
    query = f"SELECT {columns} FROM {table} SETTINGS max_block_size = 1, max_threads = 1"
    info, descriptor = poll(flight.FlightDescriptor.for_command(query).serialize())
    info, descriptor = poll(descriptor)

    truncate_id = str(uuid.uuid4())
    truncate_error = []

    def truncate():
        try:
            http(f"TRUNCATE TABLE {table} SETTINGS lock_acquire_timeout = 60", truncate_id)
        except Exception as e:
            truncate_error.append(e)

    thread = threading.Thread(target=truncate)
    thread.start()
    deadline = time.monotonic() + 60
    while http(f"SELECT count() FROM system.processes WHERE query_id = '{truncate_id}'").strip() != "1":
        if not thread.is_alive():
            break
        if time.monotonic() > deadline:
            raise RuntimeError("TRUNCATE did not start")
        time.sleep(0.005)

    if mode == "finish":
        while descriptor is not None:
            info, descriptor = poll(descriptor)
    elif mode == "exception":
        try:
            poll(descriptor)
            raise RuntimeError("the query did not fail")
        except grpc.RpcError as e:
            if "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO" not in (e.details() or ""):
                raise
    else:
        try:
            results = list(client.do_action(flight.Action("CancelFlightInfo", b"\x0a" + varint(len(info)) + info), options))
        except flight.FlightUnavailableError as e:
            raise Died(e)
        if fields(results[0].body.to_pybytes()).get(1) != [1]:
            raise RuntimeError("CancelFlightInfo did not cancel the query")

    thread.join()
    if truncate_error:
        raise truncate_error[0]


results = {}


def worker(mode):
    table = f"{database}.rdb_{mode}"
    try:
        http(f"CREATE TABLE {table} (k UInt64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k")
        for _ in range(ROUNDS):
            round_trip(mode, table)
        results[mode] = "ok"
    except Died as e:
        results[mode] = f"DIED: {e}"
    except Exception as e:
        results[mode] = f"FAILED: {e}"


threads = [threading.Thread(target=worker, args=(mode,)) for mode in ("finish", "exception", "cancel")]
for t in threads:
    t.start()
for t in threads:
    t.join()
for mode in sorted(results):
    print(mode, results[mode])
EOF

$CLICKHOUSE_CLIENT -q "SELECT 'alive'"
