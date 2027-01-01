#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"
TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

echo "--- the structure, the format is detected by the file extension ---"
$CLICKHOUSE_LOCAL -q "DESCRIBE file('$DATA_DIR/zstd.mcap') FORMAT TSV" | cut -f1,2

echo "--- a message of each channel ---"
$CLICKHOUSE_LOCAL --session_timezone UTC -q "
SELECT * REPLACE (if(message_encoding = 'json', data, hex(data)) AS data)
FROM file('$DATA_DIR/zstd.mcap', MCAP)
ORDER BY log_time LIMIT 3 FORMAT Vertical"

echo "--- every kind of file has the same messages ---"
for name in zstd lz4 uncompressed unchunked no_summary attachments cli_zstd cli_lz4; do
    echo "$name: $($CLICKHOUSE_LOCAL -q "SELECT count(), sum(cityHash64(*)) FROM file('$DATA_DIR/$name.mcap', MCAP) FORMAT TSV")"
done

echo "--- a subset of columns ---"
$CLICKHOUSE_LOCAL -q "
SELECT topic, count(), max(sequence), length(argMax(data, log_time))
FROM file('$DATA_DIR/lz4.mcap', MCAP)
GROUP BY topic ORDER BY topic FORMAT TSV"

echo "--- other types of columns ---"
$CLICKHOUSE_LOCAL -q "
CREATE TABLE messages (topic String, log_time DateTime64(3, 'UTC'), sequence UInt64, data String) ENGINE = Memory;
INSERT INTO messages FROM INFILE '$DATA_DIR/unchunked.mcap' FORMAT MCAP;
SELECT * REPLACE (if(topic = '/pose', hex(data), data) AS data) FROM messages ORDER BY log_time DESC LIMIT 2 FORMAT TSV"

echo "--- a file of another writer with padding in records, a file without messages ---"
$CLICKHOUSE_LOCAL -q "
SELECT topic, toUnixTimestamp64Nano(log_time), sequence, hex(data), schema_name FROM file('$DATA_DIR/padded.mcap', MCAP) LIMIT 2;
SELECT count(sequence) FROM file('$DATA_DIR/padded.mcap', MCAP);
SELECT count(sequence) FROM file('$TMP_DIR/valid/no_messages.mcap', MCAP)"

echo "--- the size of a block ---"
for name in zstd unchunked; do
    $CLICKHOUSE_LOCAL -q "
    SELECT max(blockSize()) FROM file('$DATA_DIR/$name.mcap', MCAP) WHERE NOT ignore(data) SETTINGS input_format_mcap_max_block_size = 3;
    SELECT max(blockSize()) FROM file('$DATA_DIR/$name.mcap', MCAP) WHERE NOT ignore(data) SETTINGS input_format_mcap_prefer_block_bytes = 1;
    SELECT count() FROM file('$DATA_DIR/$name.mcap', MCAP) SETTINGS input_format_mcap_max_block_size = 0; -- { clientError BAD_ARGUMENTS }"
done

echo "--- errors ---"
function error()
{
    $CLICKHOUSE_LOCAL -q "$1" 2>&1 | grep -o -m1 -E 'THERE_IS_NO_COLUMN|CHECKSUM_DOESNT_MATCH|INCORRECT_DATA' || echo "no error"
}

error "SELECT payload FROM file('$DATA_DIR/zstd.mcap', MCAP, 'payload String')"
error "SELECT count() FROM file('$TMP_DIR/malformed/summary_start.mcap', MCAP)"
error "SELECT sum(length(data)) FROM file('$TMP_DIR/chunk_outside_of_data.mcap', MCAP)"
$CLICKHOUSE_LOCAL -q "SELECT sum(length(data)) FROM file('$TMP_DIR/chunk_outside_of_data.mcap', MCAP) FORMAT TSV SETTINGS input_format_allow_seeks = 0"

# A changed byte of a message, so the checksum of its chunk does not match.
LC_ALL=C sed 's/step 2"/step 7"/' "$DATA_DIR/uncompressed.mcap" > "$TMP_DIR/wrong_checksum.mcap"
error "SELECT sum(length(data)) FROM file('$TMP_DIR/wrong_checksum.mcap', MCAP)"
$CLICKHOUSE_LOCAL -q "SELECT countIf(data LIKE '%step 7\"%') FROM file('$TMP_DIR/wrong_checksum.mcap', MCAP) FORMAT TSV SETTINGS input_format_mcap_verify_checksums = 0"

# The file ends inside the magic bytes, inside a chunk, before the Footer record and inside the last magic bytes.
# The queries read the messages, because a count of rows takes only the statistics at the end of a file.
size=$(stat -c %s "$DATA_DIR/zstd.mcap")
for cut in 4 500 $((size - 37)) $((size - 3)); do
    head -c "$cut" "$DATA_DIR/zstd.mcap" > "$TMP_DIR/cut.mcap"
    error "SELECT sum(length(data)) FROM file('$TMP_DIR/cut.mcap', MCAP)"
done

echo "not an MCAP file" > "$TMP_DIR/text.mcap"
error "SELECT sum(length(data)) FROM file('$TMP_DIR/text.mcap', MCAP)"
cat "$DATA_DIR/zstd.mcap" "$DATA_DIR/zstd.mcap" > "$TMP_DIR/two.mcap"
error "SELECT sum(length(data)) FROM file('$TMP_DIR/two.mcap', MCAP)"
