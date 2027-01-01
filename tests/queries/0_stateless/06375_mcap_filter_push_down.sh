#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"
TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

# Prints the rows for the condition, the numbers of chunks that were read and skipped, and the rows from a table with all the messages.
# The rows are the same. The time of a row is in nanoseconds from the first message.
function check()
{
    local source="file('$1', MCAP)"
    local condition=$2
    echo "--- $condition ---"
    # The column `data` is not in the message indexes, so the chunks are read.
    $CLICKHOUSE_LOCAL --session_timezone UTC -q "
        SELECT groupArray((topic, toUnixTimestamp64Nano(log_time) - 1767225600000000000)) FROM (SELECT topic, log_time FROM $source WHERE ($condition) AND NOT ignore(data) ORDER BY log_time) FORMAT TSV;
        SELECT 'chunks read', sumIf(value, event = 'MCAPReadChunks'), 'pruned', sumIf(value, event = 'MCAPPrunedChunks') FROM system.events FORMAT TSV;
        CREATE TABLE messages ENGINE = Memory AS SELECT * EXCEPT message FROM $source;
        SELECT groupArray((topic, toUnixTimestamp64Nano(log_time) - 1767225600000000000)) FROM (SELECT topic, log_time FROM messages WHERE $condition ORDER BY log_time) FORMAT TSV"
}

echo "=== a file of 7 chunks ==="
FILE="$DATA_DIR/zstd.mcap"
check "$FILE" "log_time >= '2026-01-01 00:00:00.012' AND log_time < '2026-01-01 00:00:00.018'"
check "$FILE" "topic = '/imu' AND log_time < '2026-01-01 00:00:00.004'"
check "$FILE" "(topic = '/log' AND log_time <= '2026-01-01 00:00:00.002') OR toStartOfSecond(log_time) > '2026-01-01 00:00:00'"
check "$FILE" "channel_id = 2 AND schema_name = 'geometry_msgs/msg/Point' AND log_time > '2026-01-01 00:00:00.025'"
check "$FILE" "sequence = 5"
check "$FILE" "topic IN (SELECT concat('/', 'log')) AND log_time < '2026-01-01 00:00:00.010'"
check "$FILE" "message_encoding = 'json' AND log_time IN (SELECT toDateTime64('2026-01-01 00:00:00.026', 9))"

echo "=== any function of the columns of a channel ==="
check "$FILE" "topic LIKE '/po%' AND log_time < '2026-01-01 00:00:00.010'"
check "$FILE" "match(topic, '^/po') AND log_time < '2026-01-01 00:00:00.010'"
check "$FILE" "upper(topic) = '/ABSENT'"
check "$FILE" "topic = '/absent' OR NOT startsWith(topic, '/')"
check "$FILE" "multiIf(channel_id > 10, 1, schema_name = '', 0, 0)"

echo "=== a file of another writer ==="
check "$DATA_DIR/cli_zstd.mcap" "message_encoding = 'cdr' AND log_time BETWEEN '2026-01-01 00:00:00.010' AND '2026-01-01 00:00:00.016'"

echo "=== a channel without messages, whose schema is not in the summary section ==="
check "$TMP_DIR/messages/unused_channel.mcap" "log_time = '2026-01-01 00:00:00.000000001'"

echo "=== no index of chunks, no chunks: only the messages of other channels are skipped ==="
check "$DATA_DIR/no_summary.mcap" "topic = '/imu' AND log_time < '2026-01-01 00:00:00.004'"
check "$DATA_DIR/unchunked.mcap" "topic = '/imu' AND log_time < '2026-01-01 00:00:00.004'"

echo "=== the statistics have wrong times: a message outside of the chunk, no chunks, a chunk without messages ==="
for name in wrong_times_in_statistics wrong_times_without_chunks wrong_times_and_empty_chunk; do
    check "$TMP_DIR/messages/$name.mcap" "log_time >= '2026-01-01 00:00:00'"
done

echo "=== messages before, between and after two chunks ==="
check "$TMP_DIR/messages/around_chunks.mcap" "log_time < '2026-01-01 00:00:00.000000001'"
check "$TMP_DIR/messages/around_chunks.mcap" "log_time >= '2026-01-01 00:00:00.000000003'"
check "$TMP_DIR/messages/around_chunks.mcap" "topic = '/camera'"

echo "=== another type of the column: the condition on the time does not skip chunks ==="
$CLICKHOUSE_LOCAL -q "
    SELECT count() FROM file('$FILE', MCAP, 'topic String, log_time DateTime64(3, \'UTC\'), data String') WHERE topic = '/pose' AND log_time < '2026-01-01 00:00:00.006' AND NOT ignore(data);
    SELECT 'chunks read', sumIf(value, event = 'MCAPReadChunks'), 'pruned', sumIf(value, event = 'MCAPPrunedChunks') FROM system.events"

echo "=== an input without seek ==="
cat "$FILE" | $CLICKHOUSE_LOCAL --session_timezone UTC --input-format MCAP --structure 'topic String, sequence UInt32, log_time DateTime64(9)' -q "
    SELECT topic, sequence FROM table WHERE topic = '/pose' AND log_time < '2026-01-01 00:00:00.006' ORDER BY log_time FORMAT TSV;
    SELECT 'chunks read', sumIf(value, event = 'MCAPReadChunks'), 'pruned', sumIf(value, event = 'MCAPPrunedChunks') FROM system.events FORMAT TSV"
