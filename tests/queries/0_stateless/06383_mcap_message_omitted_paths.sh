#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test build has no Protobuf

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"

echo "=== arrays inside a message and inside an array of messages ==="
$CLICKHOUSE_LOCAL -q "
    SELECT sequence, message_omitted_paths, toJSONString(message) FROM file('$DATA_DIR/nested_arrays.mcap', MCAP) ORDER BY sequence FORMAT TSVRaw"

echo "=== only the column of the paths ==="
$CLICKHOUSE_LOCAL -q "
    SELECT message_omitted_paths, count() FROM file('$DATA_DIR/{ros2,nested_arrays}.mcap', MCAP, 'message_omitted_paths Array(String)') GROUP BY ALL ORDER BY ALL FORMAT TSV"

echo "=== Protobuf bytes, messages that are not decoded or are JSON ==="
$CLICKHOUSE_LOCAL -q "
    SELECT _file, topic, groupUniqArrayArray(message_omitted_paths) FROM file('$DATA_DIR/{protobuf,zstd,other_encodings}.mcap', MCAP) GROUP BY ALL ORDER BY ALL FORMAT TSV"
