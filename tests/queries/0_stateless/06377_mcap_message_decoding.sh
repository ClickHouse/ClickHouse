#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"

echo "=== ROS 2 messages with every kind of field, as text ==="
$CLICKHOUSE_LOCAL -q "SELECT message FROM file('$DATA_DIR/ros2.mcap', MCAP, 'topic String, message String') WHERE topic = '/sample' FORMAT TSVRaw"

echo "=== the fields as paths of the JSON type ==="
$CLICKHOUSE_LOCAL -q "
    SELECT sequence, message.header.frame_id, message.header.stamp.sec, message.big, message.name, message.origin.z, message.samples, message.image
    FROM file('$DATA_DIR/ros2.mcap', MCAP) WHERE topic = '/sample' ORDER BY sequence FORMAT TSV"

echo "=== the types of the paths ==="
$CLICKHOUSE_LOCAL -q "
    SELECT path, groupUniqArray(type) FROM
    (
        SELECT arrayJoin(JSONAllPathsWithTypes(message)) AS path_and_type, path_and_type.1 AS path, path_and_type.2 AS type
        FROM file('$DATA_DIR/ros2.mcap', MCAP) WHERE topic = '/sample'
    )
    GROUP BY path ORDER BY path FORMAT TSV"

echo "=== the limit of the size of an array ==="
for limit in 5000 2; do
    $CLICKHOUSE_LOCAL --input_format_mcap_max_array_size_in_message "$limit" -q "
        SELECT sequence, length(message.image::Array(Nullable(Int64))), message.rgb, message.tags
        FROM file('$DATA_DIR/ros2.mcap', MCAP) WHERE topic = '/sample' ORDER BY sequence FORMAT TSV"
done

echo "=== JSON messages and a ROS 2 message of one type ==="
$CLICKHOUSE_LOCAL --session_timezone UTC -q "
    SELECT topic, message_encoding, message FROM file('$DATA_DIR/zstd.mcap', MCAP)
    WHERE log_time < '2026-01-01 00:00:00.003' ORDER BY log_time FORMAT TSV"

echo "=== messages that are not decoded, a message in big endian, a JSON array ==="
$CLICKHOUSE_LOCAL -q "
    SELECT topic, message_encoding, schema_encoding, message
    FROM file('$DATA_DIR/other_encodings.mcap', MCAP, 'topic String, log_time DateTime64(9), message_encoding String, schema_encoding String, message String')
    ORDER BY log_time FORMAT TSV"

echo "=== the structure of the format has the column ==="
$CLICKHOUSE_LOCAL -q "DESCRIBE file('$DATA_DIR/ros2.mcap', MCAP) FORMAT TSV" | grep -E '^(data|message)\b' | cut -f 1,2
$CLICKHOUSE_LOCAL -q "SELECT * FROM file('$DATA_DIR/ros2.mcap', MCAP) WHERE topic = '/text' ORDER BY sequence LIMIT 1 FORMAT Vertical" | grep -E '^(topic|message|schema_name):'

echo "=== a message that ends in the middle of a value ==="
$CLICKHOUSE_LOCAL -q "SELECT message FROM file('$DATA_DIR/damaged_message.mcap', MCAP) FORMAT Null" 2>&1 \
    | grep -o -m1 "Damaged CDR message: a value of 8 bytes is needed at 12, but the message has 17 bytes: While decoding a message of the topic '/damaged' with the schema 'test_msgs/msg/Plain'"
$CLICKHOUSE_LOCAL -q "SELECT message FROM file('$DATA_DIR/damaged_message.mcap', MCAP) FORMAT Null" 2>&1 | grep -o -m1 'INCORRECT_DATA'
$CLICKHOUSE_LOCAL -q "SELECT topic, length(data) FROM file('$DATA_DIR/damaged_message.mcap', MCAP) FORMAT TSV"
