#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the decoding of Protobuf messages needs the Protobuf library

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"
TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

$CLICKHOUSE_LOCAL --session_timezone UTC --print_pretty_type_names 0 -q "
SELECT '=== the type of the messages of the reference encoder, with a oneof and an optional field ===';
SELECT toTypeName(message) FROM file('$DATA_DIR/protobuf.mcap', MCAP) LIMIT 1 SETTINGS input_format_mcap_topic = '/sample';
SELECT message.* EXCEPT data, length(message.data) FROM file('$DATA_DIR/protobuf.mcap', MCAP) ORDER BY sequence SETTINGS input_format_mcap_topic = '/sample';
"

$CLICKHOUSE_LOCAL --session_timezone UTC --print_pretty_type_names 0 --input_format_mcap_topic /state -q "
SELECT '=== all the fields with two entries of some keys of maps, one field, an unknown enum number ===';
SELECT toTypeName(message) FROM file('$TMP_DIR/messages/protobuf.mcap', MCAP) LIMIT 1;
SELECT message.* EXCEPT raw, hex(message.raw) FROM file('$TMP_DIR/messages/protobuf.mcap', MCAP) ORDER BY sequence FORMAT Vertical;

SELECT '=== the fields of an absent message without Nullable ===';
SELECT message.id, message.stamp, message.note, message.pose FROM file('$TMP_DIR/messages/protobuf.mcap', MCAP) ORDER BY sequence SETTINGS schema_inference_make_columns_nullable = 0;

SELECT '=== a few fields, and a field that the inferred type does not have because a message type is inside of itself ===';
SELECT message.id, message.pose.level, message.poses.x, message.times, message.numbers[7] FROM file('$TMP_DIR/messages/protobuf.mcap', MCAP) ORDER BY sequence;
SELECT message FROM file('$TMP_DIR/messages/protobuf.mcap', MCAP, 'sequence UInt32, message Tuple(node Tuple(child Tuple(name Nullable(String), child Tuple(name String)), name String), id Int64)') ORDER BY sequence;

SELECT '=== an absent message is NULL as a Nullable tuple ===';
SELECT message, message.pose IS NULL FROM file('$TMP_DIR/messages/protobuf.mcap', MCAP, 'sequence UInt32, message Tuple(pose Nullable(Tuple(x Float64, level String)))') ORDER BY sequence;

SELECT '=== other types of the query ===';
SELECT message FROM file('$TMP_DIR/messages/protobuf.mcap', MCAP, 'sequence UInt32, message Tuple(level String, stamp Tuple(seconds Int64, nanos Int32), id String, named Map(String, Tuple(x Float32)), missing Array(String))') ORDER BY sequence;
"

$CLICKHOUSE_LOCAL --print_pretty_type_names 0 -q "
SELECT '=== a group of proto2 is left out ===';
SELECT toTypeName(message), message FROM file('$TMP_DIR/messages/protobuf.mcap', MCAP) SETTINGS input_format_mcap_topic = '/group';
SELECT message FROM file('$TMP_DIR/messages/protobuf.mcap', MCAP, 'message Tuple(part Tuple(x Int32))') SETTINGS input_format_mcap_topic = '/group'; -- { serverError BAD_ARGUMENTS }

SELECT '=== a schema with too many levels ===';
SELECT toTypeName(message) FROM file('$TMP_DIR/messages/protobuf.mcap', MCAP) SETTINGS input_format_mcap_topic = '/too_deep';
SELECT message FROM file('$TMP_DIR/messages/protobuf.mcap', MCAP, 'message Tuple(next Map(String, Tuple(absent Int32)))') SETTINGS input_format_mcap_topic = '/too_deep'; -- { serverError BAD_ARGUMENTS }
"
