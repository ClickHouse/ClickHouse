#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"

$CLICKHOUSE_LOCAL --session_timezone UTC --print_pretty_type_names 0 -q "
SELECT '=== ROS 2: the type of the messages of a topic and all the fields ===';
SELECT toTypeName(message) FROM file('$DATA_DIR/ros2.mcap', MCAP) LIMIT 1 SETTINGS input_format_mcap_topic = '/sample';
SELECT message.header, message.flag, message.small, message.big, message.ratio, message.value, message.name, message.short_name, message.rgb,
    message.samples, message.bounded, message.tags, message.points, message.origin, length(message.image), message.last
FROM file('$DATA_DIR/ros2.mcap', MCAP) ORDER BY sequence SETTINGS input_format_mcap_topic = '/sample' FORMAT Vertical;

SELECT '=== a few fields, a field of the elements of an array, the other columns ===';
SELECT topic, log_time, sequence, message.last, message.header.stamp, message.points.x, length(data)
FROM file('$DATA_DIR/ros2.mcap', MCAP) ORDER BY sequence SETTINGS input_format_mcap_topic = '/sample';

SELECT '=== JSON messages and a topic with two schemas have the type JSON ===';
SELECT toTypeName(message), topic, message FROM file('$DATA_DIR/typed_json.mcap', MCAP) ORDER BY sequence SETTINGS input_format_mcap_topic = '/state';
SELECT toTypeName(message), topic, message FROM file('$DATA_DIR/typed_json.mcap', MCAP) ORDER BY log_time SETTINGS input_format_mcap_topic = '/short';
SELECT toTypeName(message), topic, message FROM file('$DATA_DIR/typed_json.mcap', MCAP) ORDER BY log_time SETTINGS input_format_mcap_topic = '/mixed';

SELECT '=== the type of the query for several topics ===';
SELECT topic, sequence, message FROM file('$DATA_DIR/ros2.mcap', MCAP, 'topic String, log_time DateTime64(9), sequence UInt32, message Tuple(data String, last Nullable(Int64), header Tuple(stamp DateTime64(9)))')
ORDER BY log_time;
SELECT topic, sequence, message.last, message.data FROM file('$DATA_DIR/ros2.mcap', MCAP, 'topic String, log_time DateTime64(9), sequence UInt32, \`message.last\` UInt8, \`message.data\` Nullable(String)')
ORDER BY log_time;

SELECT '=== conditions on the fields of a message ===';
SELECT log_time, message.x FROM file('$DATA_DIR/zstd.mcap', MCAP) WHERE message.x::Float64 > 1.9 ORDER BY log_time SETTINGS input_format_mcap_topic = '/imu';
SELECT log_time, message.z FROM file('$DATA_DIR/zstd.mcap', MCAP) WHERE log_time < '2026-01-01 00:00:00.026' AND message.x > 1.5 AND message.y != 11 ORDER BY log_time SETTINGS input_format_mcap_topic = '/pose';

SELECT '=== the number of the messages of a topic ===';
SELECT count() FROM file('$DATA_DIR/ros2.mcap', MCAP) SETTINGS input_format_mcap_topic = '/sample';
SELECT count() FROM file('$DATA_DIR/ros2.mcap', MCAP);
SELECT count() FROM file('$DATA_DIR/typed_json.mcap', MCAP) SETTINGS input_format_mcap_topic = '/state';
SELECT count() FROM file('$DATA_DIR/typed_json.mcap', MCAP) SETTINGS input_format_mcap_topic = '/mixed';
SELECT count() FROM file('$DATA_DIR/no_summary.mcap', MCAP) SETTINGS input_format_mcap_topic = '/imu';

SELECT '=== files without the topic ===';
SELECT _file, count(), sum(message.x) FROM file('$DATA_DIR/{ros2,unchunked,zstd}.mcap', MCAP) GROUP BY _file ORDER BY _file SETTINGS input_format_mcap_topic = '/pose';
SELECT count(), sum(length(data)) FROM file('$DATA_DIR/ros2.mcap', MCAP, 'data String') SETTINGS input_format_mcap_topic = '/pose';

SELECT '=== errors ===';
DESCRIBE file('$DATA_DIR/ros2.mcap', MCAP) SETTINGS input_format_mcap_topic = '/pose'; -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }
SELECT message FROM file('$DATA_DIR/other_encodings.mcap', MCAP, 'message Tuple(x Float64)') SETTINGS input_format_mcap_topic = '/ros1'; -- { serverError BAD_ARGUMENTS }
SELECT message FROM file('$DATA_DIR/typed_json.mcap', MCAP, 'message Tuple(id Int64)') SETTINGS input_format_mcap_topic = '/state'; -- { serverError BAD_ARGUMENTS }
SELECT message FROM file('$DATA_DIR/other_encodings.mcap', MCAP) SETTINGS input_format_mcap_topic = '/xcdr2'; -- { serverError INCORRECT_DATA }
SELECT message FROM file('$DATA_DIR/damaged_message.mcap', MCAP) SETTINGS input_format_mcap_topic = '/damaged'; -- { serverError INCORRECT_DATA }
SELECT message FROM file('$DATA_DIR/ros2.mcap', MCAP) PREWHERE message.last = 7 SETTINGS input_format_mcap_topic = '/sample'; -- { serverError ILLEGAL_PREWHERE }

SELECT '=== a field of a value that is not a message ===';
SELECT message.header.stamp.sec FROM file('$DATA_DIR/ros2.mcap', MCAP, 'sequence UInt32, \`message.header.stamp.sec\` Int32') ORDER BY sequence SETTINGS input_format_mcap_topic = '/sample';
SELECT * FROM file('$DATA_DIR/ros2.mcap', MCAP, '\`message.header.stamp\` DateTime64(9), \`message.header.stamp.sec\` Int32') SETTINGS input_format_mcap_topic = '/sample'; -- { serverError INCORRECT_DATA }
SELECT message.last.x FROM file('$DATA_DIR/ros2.mcap', MCAP, 'message Tuple(last Tuple(x Int32))') SETTINGS input_format_mcap_topic = '/sample'; -- { serverError TYPE_MISMATCH }
"
