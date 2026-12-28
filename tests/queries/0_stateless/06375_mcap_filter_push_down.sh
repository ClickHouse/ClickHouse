#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"

# Prints the rows for the condition, the numbers of chunks that were read and skipped, and the rows from a table with all the messages.
# The rows are the same. The time of a row is in milliseconds from the first message.
function check()
{
    local source=$1
    local condition=$2
    echo "--- $condition ---"
    # The column `data` is not in the message indexes, so the chunks are read.
    $CLICKHOUSE_LOCAL --session_timezone UTC -q "
        SELECT groupArray((topic, toUnixTimestamp64Milli(log_time) - 1767225600000)) FROM (SELECT topic, log_time FROM $source WHERE ($condition) AND NOT ignore(data) ORDER BY log_time) FORMAT TSV;
        SELECT 'chunks read', sumIf(value, event = 'MCAPReadChunks'), 'pruned', sumIf(value, event = 'MCAPPrunedChunks') FROM system.events FORMAT TSV;
        CREATE TABLE messages ENGINE = Memory AS SELECT * FROM $source;
        SELECT groupArray((topic, toUnixTimestamp64Milli(log_time) - 1767225600000)) FROM (SELECT topic, log_time FROM messages WHERE $condition ORDER BY log_time) FORMAT TSV"
}

echo "=== a file of 7 chunks ==="
SOURCE="file('$DATA_DIR/zstd.mcap', MCAP)"
check "$SOURCE" "log_time >= '2026-01-01 00:00:00.012' AND log_time < '2026-01-01 00:00:00.018'"
check "$SOURCE" "topic = '/imu' AND log_time < '2026-01-01 00:00:00.004'"
check "$SOURCE" "(topic = '/log' AND log_time <= '2026-01-01 00:00:00.002') OR toStartOfSecond(log_time) > '2026-01-01 00:00:00'"
check "$SOURCE" "channel_id = 2 AND schema_name = 'geometry_msgs/msg/Point' AND log_time > '2026-01-01 00:00:00.025'"
check "$SOURCE" "topic = '/camera'"
check "$SOURCE" "sequence = 5"
check "$SOURCE" "topic LIKE '/po%' AND log_time < '2026-01-01 00:00:00.010'"
check "$SOURCE" "topic IN (SELECT concat('/', 'log')) AND log_time < '2026-01-01 00:00:00.010'"
check "$SOURCE" "channel_metadata['level'] = 'info' AND log_time IN (SELECT toDateTime64('2026-01-01 00:00:00.026', 9))"

echo "=== a file of another writer ==="
check "file('$DATA_DIR/cli_zstd.mcap', MCAP)" "message_encoding = 'cdr' AND log_time BETWEEN '2026-01-01 00:00:00.010' AND '2026-01-01 00:00:00.016'"

echo "=== a file whose statistics count only the channels that have messages ==="
check "file('$DATA_DIR/unused_channel.mcap', MCAP)" "log_time >= '2026-01-01 00:00:00.012' AND log_time < '2026-01-01 00:00:00.018'"

echo "=== the summary section has no schema of the channel without messages ==="
check "file('$DATA_DIR/unused_schema.mcap', MCAP)" "log_time >= '2026-01-01 00:00:00.012' AND log_time < '2026-01-01 00:00:00.018'"

echo "=== the channel without messages is defined again after the chunk with its schema, which is skipped ==="
check "file('$DATA_DIR/repeated_channel.mcap', MCAP)" "log_time >= '2026-01-01 00:00:00.012' AND log_time < '2026-01-01 00:00:00.018'"

echo "=== other types of the columns: the condition on the time is not used ==="
check "file('$DATA_DIR/zstd.mcap', MCAP, 'topic String, log_time DateTime64(3, \'UTC\'), data String')" "topic = '/pose' AND log_time < '2026-01-01 00:00:00.006'"

echo "=== no index of chunks, no chunks: only the messages of other channels are skipped ==="
check "file('$DATA_DIR/no_summary.mcap', MCAP)" "topic = '/imu' AND log_time < '2026-01-01 00:00:00.004'"
check "file('$DATA_DIR/unchunked.mcap', MCAP)" "topic = '/imu' AND log_time < '2026-01-01 00:00:00.004'"

echo "=== the statistics have wrong times: a message outside of the chunk, no chunks, a chunk without messages ==="
check "file('$DATA_DIR/wrong_statistics.mcap', MCAP)" "log_time >= '2026-01-01 00:00:00'"
check "file('$DATA_DIR/wrong_statistics_unchunked.mcap', MCAP)" "log_time >= '2026-01-01 00:00:00'"
check "file('$DATA_DIR/wrong_statistics_empty_chunk.mcap', MCAP)" "log_time >= '2026-01-01 00:00:00'"

echo "=== messages before, between and after two chunks ==="
check "file('$DATA_DIR/messages_around_chunks.mcap', MCAP)" "log_time < '2026-01-01 00:00:00.001'"
check "file('$DATA_DIR/messages_around_chunks.mcap', MCAP)" "log_time >= '2026-01-01 00:00:00.003'"
check "file('$DATA_DIR/messages_around_chunks.mcap', MCAP)" "topic = '/camera'"

echo "=== an input without seek ==="
cat "$DATA_DIR/zstd.mcap" | $CLICKHOUSE_LOCAL --session_timezone UTC --input-format MCAP --structure 'topic String, sequence UInt32, log_time DateTime64(9)' -q "
    SELECT topic, sequence FROM table WHERE topic = '/pose' AND log_time < '2026-01-01 00:00:00.006' ORDER BY log_time FORMAT TSV;
    SELECT 'chunks read', sumIf(value, event = 'MCAPReadChunks'), 'pruned', sumIf(value, event = 'MCAPPrunedChunks') FROM system.events FORMAT TSV"
