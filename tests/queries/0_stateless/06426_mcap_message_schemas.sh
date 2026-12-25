#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="$CUR_DIR/data_mcap/schemas.mcap"

$CLICKHOUSE_LOCAL --print_pretty_type_names 0 --input_format_mcap_topic /shape -q "
SELECT '=== a JSON Schema with allOf, anyOf, oneOf, references and unsigned integers ===';
SELECT toTypeName(message) FROM file('$FILE', MCAP) LIMIT 1;
SELECT message.* FROM file('$FILE', MCAP) ORDER BY sequence FORMAT Vertical;

SELECT '=== names with dots ===';
SELECT message.cpu, message.\`cpu.user\`, message.disk.free, message.\`disk.used\` FROM file('$FILE', MCAP) ORDER BY sequence;
SELECT message FROM file('$FILE', MCAP, 'sequence UInt32, message Tuple(\`cpu.user\` Int8, \`disk.used\` String)') ORDER BY sequence;
SELECT message.cpu.user FROM file('$FILE', MCAP, 'sequence UInt32, message Tuple(cpu Tuple(user Float64))') ORDER BY sequence;
SELECT message.cpu.system FROM file('$FILE', MCAP, 'message Tuple(cpu Tuple(system Float64))'); -- { serverError INCORRECT_DATA }

SELECT '=== the value that is not there is NULL, also if it is an object ===';
SELECT message FROM file('$FILE', MCAP, 'sequence UInt32, message Tuple(anchor Nullable(Tuple(x Float64)), disk Nullable(Tuple(free Float64)))') ORDER BY sequence;

SELECT '=== a type of the topic column that the other topics do not fit ===';
SELECT topic, sequence, message.id FROM file('$FILE', MCAP, 'topic Enum8(\'/shape\' = 1), sequence UInt32, message Tuple(id Int64)') WHERE topic = '/shape' ORDER BY sequence;
"

$CLICKHOUSE_LOCAL --input_format_mcap_topic /dots -q "
SELECT '=== two fields with one path in a message ===';
SELECT message, message.\`a.b\` FROM file('$FILE', MCAP, 'sequence UInt32, message Tuple(\`a.b\` Float64, a Tuple(b Float64))') ORDER BY sequence;
SELECT message.\`a.b\` FROM file('$FILE', MCAP, 'sequence UInt32, message Tuple(\`a.b\` Float64)') WHERE sequence > 0 ORDER BY sequence;
SELECT message.\`a.b\` FROM file('$FILE', MCAP, 'message Tuple(\`a.b\` Float64)'); -- { serverError DUPLICATE_COLUMN }
SELECT message.a.b FROM file('$FILE', MCAP, 'message Tuple(a Tuple(b Float64))'); -- { serverError DUPLICATE_COLUMN }
"

$CLICKHOUSE_LOCAL --print_pretty_type_names 0 -q "
SELECT '=== a ROS 2 schema that has each definition twice ===';
SELECT toTypeName(message), message FROM file('$FILE', MCAP) SETTINGS input_format_mcap_topic = '/repeated';
SELECT message FROM file('$FILE', MCAP) WHERE topic = '/repeated';

SELECT '=== a ROS 2 schema with an array whose elements take no bytes ===';
SELECT message FROM file('$FILE', MCAP) WHERE topic = '/no_bytes'; -- { serverError INCORRECT_DATA }
SELECT message FROM file('$FILE', MCAP, 'message Tuple(values Array(Tuple(x Array(UInt8))))') SETTINGS input_format_mcap_topic = '/no_bytes'; -- { serverError INCORRECT_DATA }
"
