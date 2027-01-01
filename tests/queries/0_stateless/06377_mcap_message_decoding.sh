#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"
TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

$CLICKHOUSE_LOCAL --session_timezone UTC -q "
SELECT '=== ROS 2 messages with every kind of field ===';
SELECT message FROM file('$DATA_DIR/ros2.mcap', MCAP) WHERE topic = '/sample' ORDER BY sequence FORMAT TSVRaw;
SELECT path_and_type.1 AS path, groupUniqArray(path_and_type.2)
FROM (SELECT arrayJoin(JSONAllPathsWithTypes(message)) AS path_and_type FROM file('$DATA_DIR/ros2.mcap', MCAP) WHERE topic = '/sample')
GROUP BY path ORDER BY path FORMAT TSVRaw;

SELECT '=== the fields as paths, a nested message as a whole, a path with a type ===';
SELECT sequence, message.header.stamp, message.name, message.value, message.samples, message.points[].y, message.^origin
FROM file('$DATA_DIR/ros2.mcap', MCAP) WHERE topic = '/sample' ORDER BY sequence;
SELECT toTypeName(message.origin.z), sum(message.origin.z), toTypeName(message.header.frame_id)
FROM file('$DATA_DIR/ros2.mcap', MCAP, 'topic String, message JSON(origin.z Float64)') WHERE topic = '/sample';

SELECT '=== the message as text ===';
SELECT message FROM file('$DATA_DIR/ros2.mcap', MCAP, 'topic String, message String') WHERE topic = '/text';

SELECT '=== large arrays and infinities ===';
SELECT sequence, length(message.image::Array(UInt8)), length(message.scans[].ranges[1]), message.scans[].ranges[1][1]
FROM file('$TMP_DIR/messages/arrays.mcap', MCAP) ORDER BY sequence;

SELECT '=== encodings, the last five are not decoded ===';
SELECT topic, message_encoding, message, message IS NULL FROM file('$TMP_DIR/messages/encodings.mcap', MCAP) ORDER BY log_time;

SELECT '=== a message that ends in the middle of a value ===';
SELECT topic, length(data) FROM file('$TMP_DIR/messages/damaged_message.mcap', MCAP);
SELECT message FROM file('$TMP_DIR/messages/damaged_message.mcap', MCAP); -- { serverError INCORRECT_DATA }"
$CLICKHOUSE_LOCAL -q "SELECT message FROM file('$TMP_DIR/messages/damaged_message.mcap', MCAP)" 2>&1 \
    | grep -o -m1 "Damaged CDR message: a value of 8 bytes is needed at 12, but the message has 17 bytes: While decoding a message of the topic '/damaged' with the schema 'test_msgs/msg/Plain'"

echo "=== a key with a dot ==="
for escape_dots in 0 1; do
    $CLICKHOUSE_LOCAL --json_type_escape_dots_in_keys "$escape_dots" -q "
        SELECT JSONAllPaths(message) FROM file('$TMP_DIR/messages/encodings.mcap', MCAP) WHERE topic = '/json_object'"
done
