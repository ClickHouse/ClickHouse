#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the fast test build has no Arrow Flight (ENABLE_LIBRARIES=0)

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A parameter bound to a prepared statement with DoPut is read back through the Arrow schema the server
# re-serializes for the reader of the batches (ArrowIPC::serializeSchemaMessage): only the top-level type of a
# parameter is replaced by a carrier type, so the types nested in a `struct` parameter go through that schema as
# they are. The value of a parameter whose type has no SQL literal is bound as its text, see the fallback of
# `parameterToSQLLiteral` in src/Server/ArrowFlight/ArrowFlightServer.cpp and the Flight SQL parameter binding of
# docs/concepts/features/connect-to-clickhouse/protocols/arrow-flight.mdx.

# Use the first python3 that really has pyarrow, so the test does not depend on which python3 comes first on PATH.
PYTHON=python3
for candidate in python3 /usr/local/bin/python3 /usr/bin/python3; do
    "$candidate" -c 'import pyarrow.flight' 2>/dev/null && PYTHON=$candidate && break
done
"$PYTHON" - "${CLICKHOUSE_HOST:-localhost}" "${CLICKHOUSE_PORT_ARROWFLIGHT:-9090}" <<'EOF'
import datetime
import decimal
import sys

import pyarrow as pa
from pyarrow import flight

def varint(n):
    out = bytearray()
    while True:
        out.append((n & 0x7F) | (0x80 if n > 0x7F else 0))
        n >>= 7
        if not n:
            return bytes(out)

def pb_field(number, payload):
    """One length-delimited protobuf field."""
    return bytes([number << 3 | 2]) + varint(len(payload)) + payload

def pb_parse(buf):
    """The length-delimited fields of a protobuf message, by their number."""
    out, i = {}, 0
    while i < len(buf):
        tag, i = buf[i], i + 1
        assert tag & 7 == 2, f"field {tag >> 3} is not length-delimited"
        n, shift = 0, 0
        while True:
            byte, i = buf[i], i + 1
            n |= (byte & 0x7F) << shift
            shift += 7
            if not byte & 0x80:
                break
        out[tag >> 3], i = buf[i:i + n], i + n
    return out

def sql_command(name, value):
    """A Flight SQL command, packed into a `google.protobuf.Any` as the command of a descriptor."""
    url = f"type.googleapis.com/arrow.flight.protocol.sql.{name}".encode()
    return flight.FlightDescriptor.for_command(pb_field(1, url) + pb_field(2, value))

client = flight.FlightClient(f"grpc://{sys.argv[1]}:{sys.argv[2]}")
opts = flight.FlightCallOptions(headers=[client.authenticate_basic_token("default", "")], timeout=30)

# ActionCreatePreparedStatementRequest { string query = 1 }, answered with
# ActionCreatePreparedStatementResult { bytes prepared_statement_handle = 1 }.
request = pb_field(1, b"SELECT ? AS p")
results = list(client.do_action(flight.Action("CreatePreparedStatement", request), opts))
handle = pb_parse(results[0].body.to_pybytes())[1]

# CommandPreparedStatementQuery { bytes prepared_statement_handle = 1 }: DoPut binds, GetFlightInfo executes.
descriptor = sql_command("CommandPreparedStatementQuery", pb_field(1, handle))

parameter = pa.struct([
    pa.field("dec", pa.decimal128(9, 2)),
    pa.field("day", pa.date32()),
    pa.field("tim", pa.time64("us")),
    pa.field("tms", pa.timestamp("us", tz="UTC")),
    pa.field("dur", pa.duration("us")),
    pa.field("ivl", pa.month_day_nano_interval()),
    pa.field("svw", pa.string_view()),
    pa.field("bvw", pa.binary_view()),
    pa.field("llt", pa.large_list(pa.int32())),
    pa.field("fsl", pa.list_(pa.int32(), 1)),
    pa.field("lvw", pa.list_view(pa.int32())),
    pa.field("llv", pa.large_list_view(pa.int32())),
    pa.field("dic", pa.dictionary(pa.int32(), pa.string())),
])
value = {
    "dec": decimal.Decimal("1.25"),
    "day": datetime.date(2021, 2, 3),
    "tim": datetime.time(1, 2, 3),
    "tms": datetime.datetime(2021, 2, 3, 4, 5, 6, tzinfo=datetime.timezone.utc),
    "dur": datetime.timedelta(microseconds=7),
    "ivl": pa.MonthDayNano([1, 2, 3]),
    "svw": "sv",
    "bvw": b"bv",
    "llt": [1],
    "fsl": [2],
    "lvw": [3],
    "llv": [4],
    "dic": "dd",
}
schema = pa.schema([pa.field("p", parameter)])
batch = pa.record_batch([pa.array([value], type=parameter)], schema=schema)

writer, reader = client.do_put(descriptor, schema, opts)
writer.write_batch(batch)
writer.done_writing()
reader.read()
writer.close()

table = pa.concat_tables(
    [client.do_get(endpoint.ticket, opts).read_all() for endpoint in client.get_flight_info(descriptor, opts).endpoints])
print(table.num_rows, "row")
print(table.column(0)[0].as_py())

client.do_action(flight.Action("ClosePreparedStatement", pb_field(1, handle)), opts)
EOF
