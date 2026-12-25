#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"
TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
mkdir -p "$TMP_DIR"

# The rows, their order and the numbers of the chunks are the same for any number of threads.
for threads in 1 4; do
    echo "=== max_parsing_threads = $threads ==="
    $CLICKHOUSE_LOCAL --session_timezone UTC --max_threads 1 --max_parsing_threads "$threads" -q "
        SELECT count(), cityHash64(groupArray((topic, log_time, publish_time, sequence, cityHash64(data), message_encoding))) FROM file('$DATA_DIR/many_chunks.mcap', MCAP);
        SELECT count(), min(sequence), max(sequence), cityHash64(groupArray((log_time, sequence))) FROM file('$DATA_DIR/many_chunks.mcap', MCAP)
            WHERE log_time BETWEEN '2026-01-01 00:00:00.100' AND '2026-01-01 00:00:00.900' AND data LIKE 'C%';
        SELECT count(), max(sequence) FROM (SELECT sequence FROM file('$DATA_DIR/many_chunks.mcap', MCAP) LIMIT 300);
        SELECT count(), cityHash64(groupArray((topic, log_time))) FROM file('$DATA_DIR/many_chunks.mcap', MCAP);
        SELECT groupArray(sequence) FROM file('$DATA_DIR/messages_around_chunks.mcap', MCAP);
        SELECT count(), max(rows) <= 100 FROM (SELECT blockSize() AS rows FROM file('$DATA_DIR/many_chunks.mcap', MCAP, 'sequence UInt32') SETTINGS input_format_mcap_max_block_size = 100)"
    $CLICKHOUSE_LOCAL --session_timezone UTC --max_threads 1 --max_parsing_threads "$threads" --input_format_mcap_use_message_index 0 -q "
        SELECT count() FROM file('$DATA_DIR/many_chunks.mcap', MCAP) WHERE log_time BETWEEN '2026-01-01 00:00:00.100' AND '2026-01-01 00:00:00.900';
        SELECT 'chunks read', sumIf(value, event = 'MCAPReadChunks'), 'pruned', sumIf(value, event = 'MCAPPrunedChunks') FROM system.events"
done

echo "=== the summary section does not have the first chunk ==="
$CLICKHOUSE_LOCAL -q "SELECT groupArray(sequence) FROM file('$DATA_DIR/missing_chunk_index.mcap', MCAP)" 2>&1 | grep -o -m1 'its index of chunks does not match its records'
$CLICKHOUSE_LOCAL -q "SELECT groupArray(sequence) FROM file('$DATA_DIR/missing_chunk_index.mcap', MCAP) SETTINGS input_format_allow_seeks = 0"

echo "=== a damaged chunk after the first parts of the file ==="
offset=$($CLICKHOUSE_LOCAL -q "SELECT chunks[70].offset + chunks[70].length - 100 FROM file('$DATA_DIR/many_chunks.mcap', MCAPMetadata)")
cp "$DATA_DIR/many_chunks.mcap" "$TMP_DIR/damaged.mcap"
head -c 50 /dev/zero | tr '\0' '\377' | dd of="$TMP_DIR/damaged.mcap" bs=1 seek="$offset" conv=notrunc status=none
$CLICKHOUSE_LOCAL --max_threads 1 --max_parsing_threads 4 -q "SELECT sum(length(data)) FROM file('$TMP_DIR/damaged.mcap', MCAP)" 2>&1 | grep -o -m1 -E 'ZSTD_DECODER_FAILED|CHECKSUM_DOESNT_MATCH|INCORRECT_DATA'
$CLICKHOUSE_LOCAL --max_threads 1 --max_parsing_threads 4 -q "SELECT count(), max(sequence) FROM (SELECT sequence, data FROM file('$TMP_DIR/damaged.mcap', MCAP) LIMIT 200) WHERE NOT ignore(data)"
