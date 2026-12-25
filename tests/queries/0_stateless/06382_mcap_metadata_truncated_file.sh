#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"
TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
mkdir -p "$TMP_DIR"

function error()
{
    $CLICKHOUSE_LOCAL "$@" 2>&1 | grep -o -m1 -E 'CANNOT_READ_ALL_DATA|INCORRECT_DATA' || echo "no error"
}

echo "=== a file that ends inside its first record, inside a chunk, after a chunk, inside the summary section, inside the last magic bytes ==="
for size in 20 2000 2186 3200 4501; do
    cut="$TMP_DIR/$size.mcap"
    head -c "$size" "$DATA_DIR/uncompressed.mcap" > "$cut"
    echo "$size bytes: $($CLICKHOUSE_LOCAL --input_format_mcap_allow_truncated_file 1 -q "
        SELECT num_messages, num_chunks, message_start_time, message_end_time, length(schemas), length(channels), length(chunks), length(attachments), length(metadata)
        FROM file('$cut', MCAPMetadata) FORMAT TSV")"
    echo "  without the setting: $(error -q "SELECT num_messages FROM file('$cut', MCAPMetadata)")"
done

echo "=== the Header record is at the start of the file ==="
$CLICKHOUSE_LOCAL --input_format_mcap_allow_truncated_file 1 -q "SELECT library, num_messages FROM file('$TMP_DIR/2000.mcap', MCAPMetadata) FORMAT TSV"
error --input_format_mcap_allow_truncated_file 1 -q "SELECT library, num_messages FROM file('$TMP_DIR/20.mcap', MCAPMetadata)"

echo "=== metadata that the file does not have, in columns without NULL ==="
$CLICKHOUSE_LOCAL --session_timezone UTC --input_format_mcap_allow_truncated_file 1 -q "
    SELECT num_messages, message_start_time FROM file('$TMP_DIR/2000.mcap', MCAPMetadata, 'num_messages UInt64, message_start_time DateTime64(9)');
    CREATE TABLE metadata (library String, num_messages UInt64 DEFAULT 5, num_chunks Nullable(UInt32)) ENGINE = File(MCAPMetadata, '$TMP_DIR/2000.mcap');
    SELECT * FROM metadata"

echo "=== the cached number of rows is only for the same value of the setting ==="
# The cache is not used for a file that was changed a moment ago.
touch -d '2026-01-01 00:00:00' "$TMP_DIR/2000.mcap"
$CLICKHOUSE_LOCAL -q "
    SELECT count() FROM file('$TMP_DIR/2000.mcap', MCAPMetadata) SETTINGS input_format_mcap_allow_truncated_file = 1;
    SELECT count() FROM file('$TMP_DIR/2000.mcap', MCAPMetadata); -- { serverError INCORRECT_DATA }"

echo "=== a file that is not an MCAP file ==="
echo "not an MCAP file, but it is long enough to hold a Footer record" > "$TMP_DIR/text.mcap"
error --input_format_mcap_allow_truncated_file 1 -q "SELECT num_messages FROM file('$TMP_DIR/text.mcap', MCAPMetadata)"
