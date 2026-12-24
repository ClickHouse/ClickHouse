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

echo "=== a path with its type in the structure, and a nested message as a whole ==="
$CLICKHOUSE_LOCAL -q "
    SELECT toTypeName(message.origin.z), sum(message.origin.z), toTypeName(message.header.frame_id)
    FROM file('$DATA_DIR/ros2.mcap', MCAP, 'topic String, message JSON(origin.z Float64)') WHERE topic = '/sample' FORMAT TSV"
$CLICKHOUSE_LOCAL -q "SELECT message.^header FROM file('$DATA_DIR/ros2.mcap', MCAP) WHERE topic = '/sample' ORDER BY sequence LIMIT 1 FORMAT TSVRaw"

echo "=== the types of the paths ==="
$CLICKHOUSE_LOCAL -q "
    SELECT path, groupUniqArray(type) FROM
    (
        SELECT arrayJoin(JSONAllPathsWithTypes(message)) AS path_and_type, path_and_type.1 AS path, path_and_type.2 AS type
        FROM file('$DATA_DIR/ros2.mcap', MCAP) WHERE topic = '/sample'
    )
    GROUP BY path ORDER BY path FORMAT TSV"

echo "=== the settings of the JSON type ==="
for escape_dots in 0 1; do
    $CLICKHOUSE_LOCAL --json_type_escape_dots_in_keys "$escape_dots" -q "
        SELECT arrayFilter(path -> path LIKE 'limit%', JSONAllPaths(message)) FROM file('$DATA_DIR/typed_json.mcap', MCAP) WHERE topic = '/state' ORDER BY sequence FORMAT TSV"
done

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

echo "=== message types of a schema that are nested too deep ==="
# The file has one schema with 30000 message types, each inside of the previous one, and one message.
$CLICKHOUSE_LOCAL -q "
    SELECT message FROM format(MCAP, 'message String', concat(
        unhex('894d434150300d0a0108000000000000000000000000000000033d2f300000000000010004000000702f4d3007000000726f73326d7367242f3000'),
        'p/M1 x\n',
        arrayStringConcat(arrayMap(i -> concat(repeat('=', 80), '\nMSG: p/M', toString(i), '\np/M', toString(i + 1), ' x\n'), range(1, 30000))),
        repeat('=', 80), '\nMSG: p/M30000\nuint8 x\n',
        unhex('04150000000000000001000100020000002f780300000063647200000000051b000000000000000100000000000000000000000000000000000000000000010000010f0400000000000000000000000214000000000000000000000000000000000000000000000000000000894d434150300d0a')))
    FORMAT Null" 2>&1 | grep -o -m1 'TOO_DEEP_RECURSION'
