#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"
TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

LONG_FILE="$TMP_DIR/valid/long.mcap"

# The rows and their order are the same for any number of threads and any size of a part.
for settings in "--max_parsing_threads 1" "--max_parsing_threads 4" "--max_parsing_threads 4 --input_format_mcap_prefer_block_bytes 1" "--max_parsing_threads 4 --input_format_mcap_prefer_block_bytes 1000"; do
    echo "=== $settings ==="
    # shellcheck disable=SC2086
    $CLICKHOUSE_LOCAL --session_timezone UTC --max_threads 1 $settings -q "
        SELECT count(), sum(length(data)), cityHash64(groupArray((topic, log_time))) FROM file('$LONG_FILE', MCAP);
        SELECT count(), min(log_time), max(log_time) FROM (SELECT log_time, data FROM file('$LONG_FILE', MCAP) LIMIT 300) WHERE NOT ignore(data);
        SELECT count(), cityHash64(groupArray((topic, log_time))) FROM file('$LONG_FILE', MCAP);
        SELECT groupArray(toUnixTimestamp64Milli(log_time) - 1767225600000) FROM file('$DATA_DIR/cli_lz4.mcap', MCAP) WHERE NOT ignore(data);
        SELECT groupArray(sequence) FROM file('$TMP_DIR/messages/around_chunks.mcap', MCAP)"
    # shellcheck disable=SC2086
    $CLICKHOUSE_LOCAL --session_timezone UTC --max_threads 1 $settings -q "
        SELECT count(sequence) FROM file('$LONG_FILE', MCAP) WHERE log_time BETWEEN '2026-01-01 00:00:00.000000100' AND '2026-01-01 00:00:00.000000900';
        SELECT 'chunks read', sumIf(value, event = 'MCAPReadChunks'), 'pruned', sumIf(value, event = 'MCAPPrunedChunks') FROM system.events"
done

echo "=== the summary section does not have the first chunk ==="
$CLICKHOUSE_LOCAL -q "SELECT groupArray(sequence) FROM file('$TMP_DIR/messages/missing_chunk_index.mcap', MCAP)" 2>&1 | grep -o -m1 'its index of chunks does not match its records'
$CLICKHOUSE_LOCAL -q "SELECT groupArray(sequence) FROM file('$TMP_DIR/messages/missing_chunk_index.mcap', MCAP) SETTINGS input_format_allow_seeks = 0"

echo "=== a damaged chunk after the first parts of the file ==="
# The size of the only message of the chunk.
offset=$($CLICKHOUSE_LOCAL -q "SELECT chunks[5000].offset + 50 FROM file('$LONG_FILE', MCAPMetadata)")
printf '\377\377\377\377\377\377\377\377' | dd of="$LONG_FILE" bs=1 seek="$offset" conv=notrunc status=none
OPTIONS="--max_threads 1 --max_parsing_threads 4 --input_format_mcap_prefer_block_bytes 1000"
# shellcheck disable=SC2086
$CLICKHOUSE_LOCAL $OPTIONS -q "SELECT sum(length(data)) FROM file('$LONG_FILE', MCAP)" 2>&1 | grep -o -m1 'INCORRECT_DATA'
# shellcheck disable=SC2086
$CLICKHOUSE_LOCAL $OPTIONS -q "SELECT count() FROM (SELECT data FROM file('$LONG_FILE', MCAP) LIMIT 200) WHERE NOT ignore(data)"
