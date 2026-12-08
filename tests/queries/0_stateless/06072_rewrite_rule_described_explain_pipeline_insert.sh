#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the fast test build has no Arrow Flight (ENABLE_LIBRARIES=0)

# A query rewritten by a query rule while only the structure of its result is requested (`GetSchema` and
# `CreatePreparedStatement` of Arrow Flight) must not act while it is described. `EXPLAIN PIPELINE` of an `INSERT`
# builds the sinks of the `INSERT`, and the sink of the `file` table function truncates the file under
# `engine_file_truncate_on_insert`, so it is refused for such a query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Rule names are global; make the name unique per test database so the test is parallel-safe.
RULE="rule_described_explain_${CLICKHOUSE_DATABASE}"
FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}.csv"

$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('${FILE}', 'CSV', 'x UInt8') SELECT number FROM numbers(3) SETTINGS engine_file_truncate_on_insert = 1;
    CREATE RULE ${RULE} AS (SELECT 424242) REWRITE TO (EXPLAIN PIPELINE INSERT INTO FUNCTION file('${FILE}', 'CSV', 'x UInt8') SELECT 1 SETTINGS engine_file_truncate_on_insert = 1);
"

python3 - "${CLICKHOUSE_HOST:-localhost}" "${CLICKHOUSE_PORT_ARROWFLIGHT:-9090}" "$RULE" <<'EOF'
import sys
import uuid

import pyarrow as pa
from pyarrow import flight

host, port, rule = sys.argv[1:4]
client = flight.FlightClient(f"grpc://{host}:{port}")
token = client.authenticate_basic_token("default", "")
options = flight.FlightCallOptions(headers=[token, (b"x-clickhouse-session-id", str(uuid.uuid4()).encode())], timeout=60)
writer, _ = client.do_put(flight.FlightDescriptor.for_command(f"SET query_rules = '{rule}'"), pa.schema([]), options)
writer.close()

try:
    schema = client.get_schema(flight.FlightDescriptor.for_command("SELECT 424242"), options).schema
    print("GetSchema:", schema.names)
except Exception as e:
    refusal = "`EXPLAIN PIPELINE` of an `INSERT`, which is not allowed when only the result structure of the query is requested"
    print("GetSchema:", "refused" if refusal in str(e) else f"error: {e}")

# The request and the result of `CreatePreparedStatement` are protobuf messages with length-delimited fields:
# the query is the field 1 of the request; the handle (shorter than 128 bytes) is the field 1 of the result,
# and `dataset_schema`, when there is one, is its field 2.
query = b"SELECT 424242"
result = list(client.do_action(flight.Action("CreatePreparedStatement", b"\x0a" + bytes([len(query)]) + query), options))[0].body.to_pybytes()
handle = result[2 : 2 + result[1]]
print("CreatePreparedStatement:", "a schema is reported" if b"\x12" == result[2 + result[1] : 3 + result[1]] else "no schema")
list(client.do_action(flight.Action("ClosePreparedStatement", b"\x0a" + bytes([len(handle)]) + handle), options))
EOF

$CLICKHOUSE_CLIENT -q "
    SELECT count() FROM file('${FILE}', 'CSV', 'x UInt8');
    DROP RULE ${RULE};
"

rm -f "${USER_FILES_PATH:?}/${FILE}"
