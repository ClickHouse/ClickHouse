#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the fast test build has no Arrow Flight (ENABLE_LIBRARIES=0)

# `CreatePreparedStatement` of Arrow Flight SQL reports the schema of the result of the statement
# (`dataset_schema`). The statement is executed later with the query rewrite rules of the session, so the
# reported schema must be the schema of the rewritten query, or be absent when it cannot be known: when the
# statement is rejected, when the rewrite is not allowed, or when the statement has parameters, which the rules
# match by their bound values.
# Preparing a statement must still have no side effects.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Rule names are global; make them unique per test database so the test is parallel-safe.
RULE_SCHEMA="rule_flight_schema_${CLICKHOUSE_DATABASE}"
RULE_PARAMETER="rule_flight_parameter_${CLICKHOUSE_DATABASE}"
RULE_DROP="rule_flight_drop_${CLICKHOUSE_DATABASE}"
RULE_REJECT="rule_flight_reject_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE victim (x UInt8) ENGINE = Memory;
    CREATE RULE ${RULE_SCHEMA} AS (SELECT toUInt8(1) AS x) REWRITE TO (SELECT toString(1) AS s);
    CREATE RULE ${RULE_PARAMETER} AS (SELECT {v:Int} AS x) REWRITE TO (SELECT toString({v:Int}) AS s);
    CREATE RULE ${RULE_DROP} AS (SELECT 987654321) REWRITE TO (DROP TABLE ${CLICKHOUSE_DATABASE}.victim);
    CREATE RULE ${RULE_REJECT} AS (SELECT 123456789) REJECT WITH 'refused by the rule of the test';
"

python3 - "${CLICKHOUSE_HOST:-localhost}" "${CLICKHOUSE_PORT_ARROWFLIGHT:-9090}" "$RULE_SCHEMA" "$RULE_PARAMETER" "$RULE_DROP" "$RULE_REJECT" <<'EOF'
import sys
import uuid

import pyarrow as pa
from pyarrow import flight

host, port, rule_schema, rule_parameter, rule_drop, rule_reject = sys.argv[1:7]
client = flight.FlightClient(f"grpc://{host}:{port}")
token = client.authenticate_basic_token("default", "")


def varint(value):
    result = b""
    while value >= 0x80:
        result += bytes([(value & 0x7F) | 0x80])
        value >>= 7
    return result + bytes([value])


def field(number, value):
    """A length-delimited field of a protobuf message."""
    return bytes([(number << 3) | 2]) + varint(len(value)) + value


def parse(message):
    """The length-delimited fields of a protobuf message, by their numbers."""
    fields = {}
    pos = 0
    while pos < len(message):
        number = message[pos] >> 3
        pos += 1
        length = 0
        shift = 0
        while True:
            byte = message[pos]
            pos += 1
            length |= (byte & 0x7F) << shift
            shift += 7
            if not byte & 0x80:
                break
        fields[number] = message[pos : pos + length]
        pos += length
    return fields


def session(rules):
    options = flight.FlightCallOptions(headers=[token, (b"x-clickhouse-session-id", str(uuid.uuid4()).encode())], timeout=60)
    if rules:
        writer, _ = client.do_put(flight.FlightDescriptor.for_command(f"SET query_rules = '{rules}'"), pa.schema([]), options)
        writer.close()
    return options


def prepare(options, query):
    """Returns the handle of the prepared statement and its `dataset_schema`, if there is one."""
    request = field(1, query.encode())  # ActionCreatePreparedStatementRequest.query
    result = parse(list(client.do_action(flight.Action("CreatePreparedStatement", request), options))[0].body.to_pybytes())
    schema = pa.ipc.read_schema(pa.BufferReader(result[2])) if result.get(2) else None
    return result[1], schema


def statement(handle):
    url = b"type.googleapis.com/arrow.flight.protocol.sql.CommandPreparedStatementQuery"
    return flight.FlightDescriptor.for_command(field(1, url) + field(2, field(1, handle)))


def bind(options, handle, value):
    batch = pa.record_batch([pa.array([value], type=pa.int64())], names=["parameter_1"])
    writer, reader = client.do_put(statement(handle), batch.schema, options)
    writer.write_batch(batch)
    writer.done_writing()
    result = reader.read()
    writer.close()
    if result:
        handle = parse(result.to_pybytes()).get(1, handle)  # DoPutPreparedStatementResult.prepared_statement_handle
    return handle


def execute(options, handle):
    try:
        info = client.get_flight_info(statement(handle), options)
        return client.do_get(info.endpoints[0].ticket, options).read_all().schema
    except Exception as e:
        for message, outcome in (("does not return rows", "refused: does not return rows"), ("refused by the rule of the test", "rejected")):
            if message in str(e):
                return outcome
        return f"error: {e}"


def names(schema):
    if schema is None:
        return "no schema"
    if isinstance(schema, str):
        return schema
    return "[" + ", ".join(schema.names) + "]"


def check(title, rules, query, parameter=None):
    options = session(rules)
    handle, prepared = prepare(options, query)
    if parameter is not None:
        handle = bind(options, handle, parameter)
    executed = execute(options, handle)
    line = f"{title}: prepared {names(prepared)}, executed {names(executed)}"
    # The types are compared only for a statement without parameters: a parameter is described as `NULL`.
    if parameter is None and prepared is not None and not isinstance(executed, str):
        line += ", same types" if prepared.types == executed.types else f", types differ: {prepared.types} and {executed.types}"
    print(line)


check("no rules", "", "SELECT toUInt8(1) AS x")
check("a rule changes the schema", rule_schema, "SELECT toUInt8(1) AS x")
check("no rules, a parameter", "", "SELECT ? AS x", 7)
check("a rule matches the bound value", rule_parameter, "SELECT ? AS x", 7)
check("a rule rewrites into DROP", rule_drop, "SELECT 987654321")
check("a rule rejects", rule_reject, "SELECT 123456789")
EOF

$CLICKHOUSE_CLIENT -q "
    EXISTS TABLE victim;
    DROP RULE ${RULE_SCHEMA};
    DROP RULE ${RULE_PARAMETER};
    DROP RULE ${RULE_DROP};
    DROP RULE ${RULE_REJECT};
    DROP TABLE victim;
"
