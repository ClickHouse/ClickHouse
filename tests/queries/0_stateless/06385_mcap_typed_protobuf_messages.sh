#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the decoding of Protobuf messages needs the Protobuf library

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"

$CLICKHOUSE_LOCAL --session_timezone UTC --print_pretty_type_names 0 --input_format_mcap_topic /state -q "
SELECT '=== the type of the messages of a topic, and messages with all the fields, with one field and with an unknown enum number ===';
SELECT toTypeName(message) FROM file('$DATA_DIR/typed_protobuf.mcap', MCAP) LIMIT 1;
SELECT message.* EXCEPT raw, hex(message.raw) FROM file('$DATA_DIR/typed_protobuf.mcap', MCAP) ORDER BY sequence FORMAT Vertical;

SELECT '=== the fields of an absent message without NULL ===';
SELECT toTypeName(message) FROM file('$DATA_DIR/typed_protobuf.mcap', MCAP) LIMIT 1 SETTINGS schema_inference_make_columns_nullable = 0;
SELECT message.id, message.stamp, message.note, message.pose FROM file('$DATA_DIR/typed_protobuf.mcap', MCAP) ORDER BY sequence SETTINGS schema_inference_make_columns_nullable = 0;

SELECT '=== a few fields, and a field that the inferred type does not have because a message type is inside of itself ===';
SELECT message.id, message.pose.level, message.poses.x, message.times FROM file('$DATA_DIR/typed_protobuf.mcap', MCAP) ORDER BY sequence;
SELECT message FROM file('$DATA_DIR/typed_protobuf.mcap', MCAP, 'sequence UInt32, message Tuple(node Tuple(child Tuple(name Nullable(String), child Tuple(name String)), name String), id Int64)') ORDER BY sequence;

SELECT '=== an absent message is NULL as a Nullable tuple ===';
SELECT message, message.pose IS NULL, message.pose.x
FROM file('$DATA_DIR/typed_protobuf.mcap', MCAP, 'sequence UInt32, message Tuple(pose Nullable(Tuple(x Float64, level String)), node Nullable(Tuple(name String, child Nullable(Tuple(name String)))))')
ORDER BY sequence SETTINGS schema_inference_make_columns_nullable = 0;

SELECT '=== other types of the query ===';
SELECT message FROM file('$DATA_DIR/typed_protobuf.mcap', MCAP, 'sequence UInt32, message Tuple(level String, stamp Tuple(seconds Int64, nanos Int32), id String, named Map(String, Tuple(x Float32)), missing Array(String))') ORDER BY sequence SETTINGS input_format_null_as_default = 0;
"

$CLICKHOUSE_LOCAL --print_pretty_type_names 0 -q "
SELECT '=== a oneof, a map of numbers and a bytes field as it is ===';
SELECT toTypeName(message) FROM file('$DATA_DIR/protobuf.mcap', MCAP) LIMIT 1 SETTINGS input_format_mcap_topic = '/sample';
SELECT message.frame_id, message.big, message.color, message.origin.x, message.numbers, message.labels, message.note, message.text, message.code, length(message.data)
FROM file('$DATA_DIR/protobuf.mcap', MCAP) ORDER BY sequence SETTINGS input_format_mcap_topic = '/sample';

SELECT '=== a group and a MessageSet of proto2 are only in the JSON object ===';
SELECT toTypeName(message), message FROM file('$DATA_DIR/protobuf_group.mcap', MCAP) SETTINGS input_format_mcap_topic = '/group';
SELECT message FROM file('$DATA_DIR/protobuf_group.mcap', MCAP);
SELECT message FROM file('$DATA_DIR/protobuf_group.mcap', MCAP, 'message Tuple(part Tuple(x Int32))'); -- { serverError BAD_ARGUMENTS }
SELECT message FROM file('$DATA_DIR/protobuf_group.mcap', MCAP, 'message Tuple(set Tuple(\`[grouped.item]\` Tuple(x Int32)))'); -- { serverError BAD_ARGUMENTS }
"
