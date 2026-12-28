#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"

# Prints the rows in the order of the file and the numbers of chunks that were read, taken from their message index and
# skipped, with the message index and without it. The rows are the same. The time of a row is in milliseconds from the first message.
function check()
{
    local source=$1
    local columns=$2
    local condition=$3
    echo "--- $columns WHERE $condition ---"
    # The column `sequence` is not in the message index.
    for use_message_index in "1" "NOT ignore(sequence)"; do
        $CLICKHOUSE_LOCAL --session_timezone UTC --max_threads 1 -q "
            SELECT groupArray(tuple($columns)) FROM (SELECT * REPLACE (toUnixTimestamp64Milli(log_time) - 1767225600000 AS log_time) FROM (SELECT $columns FROM $source WHERE ($condition) AND $use_message_index)) FORMAT TSV;
            SELECT 'chunks read', sumIf(value, event = 'MCAPReadChunks'), 'from the message index', sumIf(value, event = 'MCAPReadMessageIndexes'),
                'pruned', sumIf(value, event = 'MCAPPrunedChunks') FROM system.events FORMAT TSV"
    done
}

echo "=== a file of 7 chunks ==="
SOURCE="file('$DATA_DIR/zstd.mcap', MCAP)"
check "$SOURCE" "topic, log_time" "1"
check "$SOURCE" "log_time, channel_id, schema_name, message_encoding" "log_time >= '2026-01-01 00:00:00.012' AND log_time < '2026-01-01 00:00:00.018'"
check "$SOURCE" "topic, log_time" "topic = '/log' AND log_time > '2026-01-01 00:00:00.020'"

echo "=== the message index does not have these columns ==="
check "$SOURCE" "topic, log_time, sequence" "log_time < '2026-01-01 00:00:00.003'"
check "$SOURCE" "topic, log_time, publish_time" "log_time < '2026-01-01 00:00:00.003'"

echo "=== a file whose statistics count only the channels that have messages ==="
check "file('$DATA_DIR/unused_channel.mcap', MCAP)" "topic, log_time" "log_time < '2026-01-01 00:00:00.003'"
check "file('$DATA_DIR/unused_schema.mcap', MCAP)" "topic, log_time" "log_time < '2026-01-01 00:00:00.003'"

echo "=== files of other writers, the second one has padding in the message index ==="
check "file('$DATA_DIR/cli_zstd.mcap', MCAP)" "topic, log_time" "log_time < '2026-01-01 00:00:00.006'"
$CLICKHOUSE_LOCAL --max_threads 1 -q "
    SELECT groupArray((topic, toUnixTimestamp64Nano(log_time))) FROM file('$DATA_DIR/padded.mcap', MCAP) FORMAT TSV;
    SELECT 'chunks read', sumIf(value, event = 'MCAPReadChunks'), 'from the message index', sumIf(value, event = 'MCAPReadMessageIndexes') FROM system.events FORMAT TSV"

echo "=== a message outside of chunks and a message index with padding that looks like one more entry ==="
check "file('$DATA_DIR/padded_message_index.mcap', MCAP)" "topic, log_time, data" "1"
check "file('$DATA_DIR/padded_message_index.mcap', MCAP)" "topic, log_time" "1"
check "file('$DATA_DIR/padded_message_index.mcap', MCAP)" "topic, log_time" "log_time > '2026-01-02 00:00:00'"

echo "=== no index of chunks, no chunks ==="
check "file('$DATA_DIR/no_summary.mcap', MCAP)" "topic, log_time" "log_time < '2026-01-01 00:00:00.003'"
check "file('$DATA_DIR/unchunked.mcap', MCAP)" "topic, log_time" "log_time < '2026-01-01 00:00:00.003'"

echo "=== count() takes the number of messages from the statistics of the file ==="
for name in zstd unchunked no_summary empty; do
    echo "$name: $($CLICKHOUSE_LOCAL -q "
        SELECT count() FROM file('$DATA_DIR/$name.mcap', MCAP) FORMAT TSV;
        SELECT 'chunks read', sumIf(value, event = 'MCAPReadChunks') FROM system.events FORMAT TSV" | tr '\n' ' ')"
done
echo "an input without seek: $(cat "$DATA_DIR/zstd.mcap" | $CLICKHOUSE_LOCAL --input-format MCAP --structure 'topic String' -q "
    SELECT count() FROM table FORMAT TSV;
    SELECT 'chunks read', sumIf(value, event = 'MCAPReadChunks') FROM system.events FORMAT TSV" | tr '\n' ' ')"
