#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the fast test build has no Arrow Flight (ENABLE_LIBRARIES=0)

# `CreatePreparedStatement` of Arrow Flight SQL reports the schema of the result of the statement
# (`dataset_schema`). The statement is executed later with the query rewrite rules of the session, so the rules
# are applied when its result is described as well: the reported schema is the schema of the rewritten query, and
# it is absent when the statement is rejected or when the result of the rewrite cannot be read. A statement with
# parameters is described with `NULL` in place of each parameter, so only a rule that does not depend on the bound
# values is reflected in the schema. Preparing a statement must still have no side effects.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Rule names are global; make them unique per test database so the test is parallel-safe.
RULE_SCHEMA="rule_flight_schema_${CLICKHOUSE_DATABASE}"
RULE_EXPRESSION="rule_flight_expression_${CLICKHOUSE_DATABASE}"
RULE_VALUE="rule_flight_value_${CLICKHOUSE_DATABASE}"
RULE_DROP="rule_flight_drop_${CLICKHOUSE_DATABASE}"
RULE_REJECT="rule_flight_reject_${CLICKHOUSE_DATABASE}"
RULE_FORMAT="rule_flight_format_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE victim (x UInt8) ENGINE = Memory;
    CREATE RULE ${RULE_SCHEMA} AS (SELECT toUInt8(1) AS x) REWRITE TO (SELECT toString(1) AS s);
    CREATE RULE ${RULE_EXPRESSION} AS (SELECT {e:Expression} AS x) REWRITE TO (SELECT toString({e:Expression}) AS s);
    CREATE RULE ${RULE_VALUE} AS (SELECT {v:Int} AS x) REWRITE TO (SELECT toString({v:Int}) AS s);
    CREATE RULE ${RULE_DROP} AS (SELECT 987654321) REWRITE TO (DROP TABLE ${CLICKHOUSE_DATABASE}.victim);
    CREATE RULE ${RULE_REJECT} AS (SELECT 123456789) REJECT WITH 'refused by the rule of the test';
    CREATE RULE ${RULE_FORMAT} AS (SELECT 31337) REWRITE TO (SELECT 1 AS a FORMAT JSON);
"

python3 - "${CLICKHOUSE_HOST:-localhost}" "${CLICKHOUSE_PORT_ARROWFLIGHT:-9090}" \
    "$RULE_SCHEMA" "$RULE_EXPRESSION" "$RULE_VALUE" "$RULE_DROP" "$RULE_REJECT" "$RULE_FORMAT" <<'EOF'
import sys
import uuid

import pyarrow as pa
from pyarrow import flight

host, port, rule_schema, rule_expression, rule_value, rule_drop, rule_reject, rule_format = sys.argv[1:9]
client = flight.FlightClient(f"grpc://{host}:{port}")
token = client.authenticate_basic_token("default", "")


def varint(value):
    result = b""
    while value >= 0x80:
        result += bytes([(value & 0x7F) | 0x80])
        value >>= 7
    return result + bytes([value])


def read_varint(message, pos):
    value = 0
    shift = 0
    while True:
        byte = message[pos]
        pos += 1
        value |= (byte & 0x7F) << shift
        shift += 7
        if not byte & 0x80:
            return value, pos


def field(number, value):
    """A length-delimited field of a protobuf message."""
    return varint((number << 3) | 2) + varint(len(value)) + value


def parse(message):
    """The length-delimited fields of a protobuf message, by their numbers. The other fields are skipped."""
    fields = {}
    pos = 0
    while pos < len(message):
        tag, pos = read_varint(message, pos)
        number, wire_type = tag >> 3, tag & 7
        if wire_type == 0:
            _, pos = read_varint(message, pos)
        elif wire_type == 1:
            pos += 8
        elif wire_type == 5:
            pos += 4
        else:
            length, pos = read_varint(message, pos)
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
    request = field(1, query.encode())  # `ActionCreatePreparedStatementRequest.query`
    result = parse(list(client.do_action(flight.Action("CreatePreparedStatement", request), options))[0].body.to_pybytes())
    schema = pa.ipc.read_schema(pa.BufferReader(result[2])) if result.get(2) else None
    return result[1], schema


def close(options, handle):
    request = field(1, handle)  # `ActionClosePreparedStatementRequest.prepared_statement_handle`
    list(client.do_action(flight.Action("ClosePreparedStatement", request), options))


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
        handle = parse(result.to_pybytes()).get(1, handle)  # `DoPutPreparedStatementResult.prepared_statement_handle`
    return handle


def execute(options, handle):
    try:
        info = client.get_flight_info(statement(handle), options)
        return client.do_get(info.endpoints[0].ticket, options).read_all().schema
    except Exception as e:
        for message, outcome in (
            ("does not return rows", "refused: does not return rows"),
            ("refused by the rule of the test", "rejected"),
            ("only 'Arrow' format is supported", "refused: not the Arrow format"),
        ):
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
    try:
        if parameter is not None:
            handle = bind(options, handle, parameter)
        executed = execute(options, handle)
    finally:
        # The number of prepared statements of a user is limited, and the test can run many times in parallel.
        close(options, handle)
    line = f"{title}: prepared {names(prepared)}, executed {names(executed)}"
    # The types are compared only for a statement without parameters: a parameter is described as `NULL`.
    if parameter is None and prepared is not None and not isinstance(executed, str):
        line += ", same types" if prepared.types == executed.types else f", types differ: {prepared.types} and {executed.types}"
    print(line)


check("no rules", "", "SELECT toUInt8(1) AS x")
check("a rule changes the schema", rule_schema, "SELECT toUInt8(1) AS x")
check("no rules, a parameter", "", "SELECT ? AS x", 7)
check("a rule that does not depend on the parameter", rule_expression, "SELECT ? AS x", 7)
# The reported schema is a best guess here: the rule matches an integer, and the parameter is described as `NULL`.
check("a rule that matches the bound value", rule_value, "SELECT ? AS x", 7)
check("a rule rewrites into DROP", rule_drop, "SELECT 987654321")
check("a rule rejects", rule_reject, "SELECT 123456789")
check("a rule adds a format", rule_format, "SELECT 31337")
EOF

$CLICKHOUSE_CLIENT -q "
    EXISTS TABLE victim;
    DROP RULE ${RULE_SCHEMA};
    DROP RULE ${RULE_EXPRESSION};
    DROP RULE ${RULE_VALUE};
    DROP RULE ${RULE_DROP};
    DROP RULE ${RULE_REJECT};
    DROP RULE ${RULE_FORMAT};
    DROP TABLE victim;
"
