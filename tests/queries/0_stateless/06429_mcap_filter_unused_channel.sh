#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"

# Only the channel /used has a message and the metadata `rate`.
for allow_seeks in 1 0
do
    echo "=== a value that a channel without messages does not have, input_format_allow_seeks = $allow_seeks ==="
    $CLICKHOUSE_LOCAL --input_format_allow_seeks "$allow_seeks" -q "
        SELECT topic FROM file('$DATA_DIR/unused_channel_metadata.mcap', MCAP) WHERE toUInt64(channel_metadata['rate']) > 10;
        SELECT topic FROM file('$DATA_DIR/unused_channel_metadata.mcap', MCAP) WHERE topic LIKE '/%' AND toUInt64(channel_metadata['rate']) > 10;
        SELECT topic FROM file('$DATA_DIR/unused_channel_metadata.mcap', MCAP) WHERE throwIf(topic = '/unused') = 0"
done

echo "=== a value that the channel of a message does not have ==="
$CLICKHOUSE_LOCAL -q "SELECT topic FROM file('$DATA_DIR/unused_channel_metadata.mcap', MCAP) WHERE toUInt64(channel_metadata['absent']) > 10" 2>&1 | grep -o -m1 'Cannot parse UInt64 from String'

# Prints the number of rows and the numbers of chunks that were read and skipped. The file has 7 chunks.
function check()
{
    echo "--- $1 ---"
    # The column `data` is not in the message indexes, so the chunks are read.
    $CLICKHOUSE_LOCAL -q "
        SELECT 'rows', count() FROM file('$DATA_DIR/zstd.mcap', MCAP) WHERE ($1) AND NOT ignore(data);
        SELECT 'chunks read', sumIf(value, event = 'MCAPReadChunks'), 'pruned', sumIf(value, event = 'MCAPPrunedChunks') FROM system.events"
}

echo "=== the other parts of the condition still skip chunks ==="
check "topic = '/absent' AND toUInt64(channel_metadata['rate']) > 10"
check "topic = '/absent' OR NOT (topic LIKE '/%')"
check "topic IN ('/absent', '/missing')"
check "channel_id > 10 AND channel_id"
check "channel_id AND length(toString(channel_id)) = 1"
