#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test build has no Protobuf

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"

echo "=== arrays inside a message and inside an array of messages ==="
$CLICKHOUSE_LOCAL --input_format_mcap_max_array_size_in_message 3 -q "
    SELECT sequence, message_omitted_paths, toJSONString(message) FROM file('$DATA_DIR/nested_arrays.mcap', MCAP) ORDER BY sequence FORMAT TSVRaw"

echo "=== the limit by default ==="
$CLICKHOUSE_LOCAL -q "
    SELECT topic, sequence, message_omitted_paths, isNull(message.image), isNull(message.rgb)
    FROM file('$DATA_DIR/ros2.mcap', MCAP) ORDER BY topic, sequence FORMAT TSV"

echo "=== only the column of the paths ==="
$CLICKHOUSE_LOCAL --input_format_mcap_max_array_size_in_message 1 -q "
    SELECT message_omitted_paths, count() FROM file('$DATA_DIR/ros2.mcap', MCAP, 'message_omitted_paths Array(String)') GROUP BY ALL ORDER BY ALL FORMAT TSV"

echo "=== Protobuf: a repeated field, bytes, a map and an extension ==="
$CLICKHOUSE_LOCAL --input_format_mcap_max_array_size_in_message 2 -q "
    SELECT sequence, message_omitted_paths FROM file('$DATA_DIR/protobuf.mcap', MCAP) ORDER BY sequence FORMAT TSV"
$CLICKHOUSE_LOCAL --input_format_mcap_max_array_size_in_message 0 -q "
    SELECT topic, message_omitted_paths FROM file('$DATA_DIR/{protobuf_repeated_map_key,protobuf_extensions}.mcap', MCAP) ORDER BY ALL FORMAT TSV"

echo "=== messages that are not decoded or are JSON ==="
$CLICKHOUSE_LOCAL --input_format_mcap_max_array_size_in_message 0 -q "
    SELECT topic, sum(length(message_omitted_paths)) FROM file('$DATA_DIR/{zstd,other_encodings}.mcap', MCAP) GROUP BY topic ORDER BY topic FORMAT TSV"
