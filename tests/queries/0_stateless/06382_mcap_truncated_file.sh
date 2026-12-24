#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"
TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
mkdir -p "$TMP_DIR"

ROW="cityHash64(topic, log_time, publish_time, sequence, data)"

function error()
{
    $CLICKHOUSE_LOCAL -q "$1" 2>&1 | grep -o -m1 -E 'CANNOT_READ_ALL_DATA|INCORRECT_DATA' || echo "no error"
}

# The rows of a file that is cut after `$2` bytes, and the same number of the first rows of the whole file.
function check()
{
    local cut="$TMP_DIR/$1_$2.mcap"
    head -c "$2" "$DATA_DIR/$1.mcap" > "$cut"

    local rows
    rows=$($CLICKHOUSE_LOCAL --max_threads 1 --input_format_mcap_allow_truncated_file 1 -q "SELECT count(), cityHash64(groupArray($ROW)) FROM file('$cut', MCAP) FORMAT TSV")
    local count
    count=$(echo "$rows" | cut -f1)
    local first_rows
    first_rows=$($CLICKHOUSE_LOCAL --max_threads 1 -q "SELECT count(), cityHash64(groupArray(row)) FROM (SELECT $ROW AS row FROM file('$DATA_DIR/$1.mcap', MCAP) LIMIT $count) FORMAT TSV")

    echo "$1 cut at $2: $count rows, $([ "$rows" == "$first_rows" ] && echo "the first rows of the file" || echo "$rows instead of $first_rows")"
    echo "  count: $($CLICKHOUSE_LOCAL --input_format_mcap_allow_truncated_file 1 -q "SELECT count() FROM file('$cut', MCAP) FORMAT TSV")"
    echo "  with a condition: $($CLICKHOUSE_LOCAL --input_format_mcap_allow_truncated_file 1 -q "SELECT count() FROM file('$cut', MCAP) WHERE log_time >= '2026-01-01 00:00:00' AND topic != '' FORMAT TSV SETTINGS session_timezone = 'UTC'")"
    echo "  metadata: $($CLICKHOUSE_LOCAL --input_format_mcap_allow_truncated_file 1 -q "SELECT library, num_messages, num_chunks, message_start_time, length(channels), length(chunks) FROM file('$cut', MCAPMetadata) FORMAT TSV")"
    echo "  without the setting: $(error "SELECT sum(length(data)) FROM file('$cut', MCAP)"), $(error "SELECT count() FROM file('$cut', MCAP)"), $(error "SELECT num_messages FROM file('$cut', MCAPMetadata)")"
}

echo "=== a file that ends inside a chunk, after a chunk, inside the summary section and inside the last magic bytes ==="
check uncompressed 2000
check uncompressed 2186
check uncompressed 3200
check uncompressed 4501

echo "=== compressed chunks and messages outside of chunks ==="
check zstd 1500
check unchunked 1000

echo "=== metadata that the file does not have, in columns without NULL ==="
$CLICKHOUSE_LOCAL --session_timezone UTC --input_format_mcap_allow_truncated_file 1 -q "
    SELECT num_messages, message_start_time FROM file('$TMP_DIR/zstd_1500.mcap', MCAPMetadata, 'num_messages UInt64, message_start_time DateTime64(9)');
    CREATE TABLE metadata (library String, num_messages UInt64 DEFAULT 5, num_chunks Nullable(UInt32)) ENGINE = File(MCAPMetadata, '$TMP_DIR/zstd_1500.mcap');
    SELECT * FROM metadata"

echo "=== the cached number of rows is only for the same value of the setting ==="
# The cache is not used for a file that was changed a moment ago.
touch -d '2026-01-01 00:00:00' "$TMP_DIR/zstd_1500.mcap"
$CLICKHOUSE_LOCAL -q "
    SELECT count() FROM file('$TMP_DIR/zstd_1500.mcap', MCAP) SETTINGS input_format_mcap_allow_truncated_file = 1;
    SELECT count() FROM file('$TMP_DIR/zstd_1500.mcap', MCAP); -- { serverError INCORRECT_DATA }
    SELECT count() FROM file('$TMP_DIR/zstd_1500.mcap', MCAPMetadata) SETTINGS input_format_mcap_allow_truncated_file = 1;
    SELECT count() FROM file('$TMP_DIR/zstd_1500.mcap', MCAPMetadata); -- { serverError INCORRECT_DATA }"

echo "=== an input without seek ==="
head -c 2000 "$DATA_DIR/uncompressed.mcap" | $CLICKHOUSE_LOCAL --input_format_mcap_allow_truncated_file 1 --input-format MCAP --structure 'topic String, sequence UInt32' -q "SELECT count(), max(sequence) FROM table FORMAT TSV"
head -c 2000 "$DATA_DIR/uncompressed.mcap" | $CLICKHOUSE_LOCAL --input-format MCAP --structure 'topic String, sequence UInt32' -q "SELECT count() FROM table" 2>&1 | grep -o -m1 'CANNOT_READ_ALL_DATA'

echo "=== a file that is not an MCAP file ==="
echo "not an MCAP file, but it is long enough to hold a Footer record" > "$TMP_DIR/text.mcap"
$CLICKHOUSE_LOCAL --input_format_mcap_allow_truncated_file 1 -q "SELECT count() FROM file('$TMP_DIR/text.mcap', MCAP)" 2>&1 | grep -o -m1 'INCORRECT_DATA'
$CLICKHOUSE_LOCAL --input_format_mcap_allow_truncated_file 1 -q "SELECT num_messages FROM file('$TMP_DIR/text.mcap', MCAPMetadata)" 2>&1 | grep -o -m1 'INCORRECT_DATA'
