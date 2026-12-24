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

SELECT '=== JSON: the type is made from the JSON Schema of the topic ===';
SELECT toTypeName(message) FROM file('$DATA_DIR/typed_json.mcap', MCAP) LIMIT 1 SETTINGS input_format_mcap_topic = '/state';
SELECT message FROM file('$DATA_DIR/typed_json.mcap', MCAP) ORDER BY sequence SETTINGS input_format_mcap_topic = '/state' FORMAT JSONEachRow;
SELECT message.position.y, message.target.x, message.path.x, message.extra FROM file('$DATA_DIR/typed_json.mcap', MCAP) ORDER BY sequence SETTINGS input_format_mcap_topic = '/state';
SELECT toTypeName(message) FROM file('$DATA_DIR/typed_json.mcap', MCAP) LIMIT 1 SETTINGS input_format_mcap_topic = '/state', schema_inference_make_columns_nullable = 1;
SELECT toTypeName(message) FROM file('$DATA_DIR/typed_json.mcap', MCAP) LIMIT 1 SETTINGS input_format_mcap_topic = '/state', schema_inference_make_columns_nullable = 0;

SELECT '=== a topic without a schema and a topic with two schemas have JSON ===';
SELECT toTypeName(message), topic, message FROM file('$DATA_DIR/typed_json.mcap', MCAP) ORDER BY log_time SETTINGS input_format_mcap_topic = '/short';
SELECT toTypeName(message), topic, message FROM file('$DATA_DIR/typed_json.mcap', MCAP) ORDER BY log_time SETTINGS input_format_mcap_topic = '/mixed';

SELECT '=== the type of the query for several topics and encodings ===';
SELECT topic, message FROM file('$DATA_DIR/zstd.mcap', MCAP, 'topic String, log_time DateTime64(9), message Tuple(y Float32, x Nullable(Float64), msg String)')
WHERE log_time < '2026-01-01 00:00:00.005' ORDER BY log_time;
SELECT topic, message FROM file('$DATA_DIR/typed_json.mcap', MCAP, 'topic String, log_time DateTime64(9), message Tuple(id Nullable(UInt8), position Tuple(x String, y Nullable(Float32)), x Int32)')
ORDER BY log_time;
SELECT topic, message.x, message.y FROM file('$DATA_DIR/zstd.mcap', MCAP, 'topic String, log_time DateTime64(9), \`message.x\` Float64, \`message.y\` Nullable(Int32)')
WHERE log_time < '2026-01-01 00:00:00.005' ORDER BY log_time;

SELECT '=== conditions on the fields of a message ===';
SELECT log_time, message.x FROM file('$DATA_DIR/zstd.mcap', MCAP) WHERE message.x > 1.9 ORDER BY log_time SETTINGS input_format_mcap_topic = '/imu';
SELECT log_time, message.z FROM file('$DATA_DIR/zstd.mcap', MCAP) PREWHERE log_time < '2026-01-01 00:00:00.026' WHERE message.x > 1.5 AND message.y != 11 ORDER BY log_time SETTINGS input_format_mcap_topic = '/pose';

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
SELECT message FROM file('$DATA_DIR/other_encodings.mcap', MCAP, 'message Tuple(x Float64)') SETTINGS input_format_mcap_topic = '/json_array'; -- { serverError INCORRECT_DATA }
SELECT message FROM file('$DATA_DIR/other_encodings.mcap', MCAP) SETTINGS input_format_mcap_topic = '/xcdr2'; -- { serverError INCORRECT_DATA }
SELECT message FROM file('$DATA_DIR/damaged_message.mcap', MCAP) SETTINGS input_format_mcap_topic = '/damaged'; -- { serverError INCORRECT_DATA }
SELECT message FROM file('$DATA_DIR/typed_json.mcap', MCAP, 'message Tuple(position Float64)') SETTINGS input_format_mcap_topic = '/state'; -- { serverError INCORRECT_DATA }
"
