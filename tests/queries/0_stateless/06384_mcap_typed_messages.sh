#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"
TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

$CLICKHOUSE_LOCAL --session_timezone UTC --print_pretty_type_names 0 -q "
SELECT '=== the type of the messages of a topic and all the fields ===';
SELECT toTypeName(message) FROM file('$DATA_DIR/ros2.mcap', MCAP) LIMIT 1 SETTINGS input_format_mcap_topic = '/sample';
SELECT message.* EXCEPT image, length(message.image)
FROM file('$DATA_DIR/ros2.mcap', MCAP) ORDER BY sequence SETTINGS input_format_mcap_topic = '/sample' FORMAT Vertical;

SELECT '=== the type without Nullable ===';
SELECT toTypeName(message) FROM file('$DATA_DIR/ros2.mcap', MCAP) LIMIT 1 SETTINGS input_format_mcap_topic = '/sample', schema_inference_make_columns_nullable = 0;

SELECT '=== a few fields, a field of the elements of an array, the other columns ===';
SELECT topic, log_time, sequence, message.last, message.header.stamp, message.points.x, length(_data)
FROM file('$DATA_DIR/ros2.mcap', MCAP) ORDER BY sequence SETTINGS input_format_mcap_topic = '/sample';

SELECT '=== conditions on the fields of a message, JSON messages ===';
SELECT log_time, message.z FROM file('$DATA_DIR/zstd.mcap', MCAP) WHERE log_time < '2026-01-01 00:00:00.010' AND message.x > 1.5 AND message.y != 2 ORDER BY log_time SETTINGS input_format_mcap_topic = '/pose';
SELECT toTypeName(message), log_time, message.x FROM file('$DATA_DIR/zstd.mcap', MCAP) WHERE message.x::Float64 > 2.5 ORDER BY log_time SETTINGS input_format_mcap_topic = '/imu';

SELECT '=== a structure with the fields of several topics ===';
SELECT topic, sequence, message FROM file('$DATA_DIR/ros2.mcap', MCAP, 'topic String, log_time DateTime64(9), sequence UInt32, message Tuple(data String, last Nullable(Int64), header Tuple(stamp DateTime64(9)))')
ORDER BY log_time LIMIT 2;
SELECT topic, sequence, message.last, message.data FROM file('$DATA_DIR/ros2.mcap', MCAP, 'topic String, log_time DateTime64(9), sequence UInt32, \`message.last\` UInt8, \`message.data\` Nullable(String)')
ORDER BY log_time LIMIT 2;

SELECT '=== the number of the messages of a topic ===';
SELECT count() FROM file('$DATA_DIR/ros2.mcap', MCAP) SETTINGS input_format_mcap_topic = '/sample';
SELECT count() FROM file('$DATA_DIR/ros2.mcap', MCAP);
SELECT count() FROM file('$DATA_DIR/no_summary.mcap', MCAP) SETTINGS input_format_mcap_topic = '/imu';

SELECT '=== files without the topic ===';
SELECT _file, count(), sum(message.x) FROM file('$DATA_DIR/{ros2,unchunked,zstd}.mcap', MCAP) GROUP BY _file ORDER BY _file SETTINGS input_format_mcap_topic = '/pose';

SELECT '=== a field of a value that is not a message ===';
SELECT message.header.stamp.sec FROM file('$DATA_DIR/ros2.mcap', MCAP, 'sequence UInt32, \`message.header.stamp.sec\` Int32') ORDER BY sequence LIMIT 1 SETTINGS input_format_mcap_topic = '/sample';
SELECT * FROM file('$DATA_DIR/ros2.mcap', MCAP, '\`message.header.stamp\` DateTime64(9), \`message.header.stamp.sec\` Int32') SETTINGS input_format_mcap_topic = '/sample'; -- { serverError INCORRECT_DATA }
SELECT message.last.x FROM file('$DATA_DIR/ros2.mcap', MCAP, 'message Tuple(last Tuple(x Int32))') SETTINGS input_format_mcap_topic = '/sample'; -- { serverError INCORRECT_DATA }

SELECT '=== errors ===';
SELECT message FROM file('$TMP_DIR/messages/encodings.mcap', MCAP, 'message Tuple(x Float64)') SETTINGS input_format_mcap_topic = '/ros1'; -- { serverError BAD_ARGUMENTS }
SELECT message FROM file('$TMP_DIR/messages/encodings.mcap', MCAP, 'message Tuple(x Float64)') SETTINGS input_format_mcap_topic = '/json_object'; -- { serverError BAD_ARGUMENTS }
SELECT message FROM file('$TMP_DIR/messages/encodings.mcap', MCAP) SETTINGS input_format_mcap_topic = '/xcdr2'; -- { serverError INCORRECT_DATA }
SELECT message FROM file('$DATA_DIR/ros2.mcap', MCAP) PREWHERE message.last = 7 SETTINGS input_format_mcap_topic = '/sample'; -- { serverError ILLEGAL_PREWHERE }
"
