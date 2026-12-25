#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"
TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$DATA_DIR/generate.py" "$TMP_DIR"

echo "--- schema, the format is detected by the file extension ---"
$CLICKHOUSE_LOCAL -q "DESCRIBE file('$DATA_DIR/zstd.mcap') FORMAT TSV" | cut -f1,2

echo "--- a message of each channel ---"
$CLICKHOUSE_LOCAL -q "
SELECT * EXCEPT (data, log_time, publish_time),
    toTimeZone(log_time, 'UTC') AS log_time, toTimeZone(publish_time, 'UTC') AS publish_time,
    if(message_encoding = 'json', data, hex(data)) AS data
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
$CLICKHOUSE_LOCAL -q "SELECT count() FROM file('$DATA_DIR/lz4.mcap', MCAP) FORMAT TSV"

echo "--- other types of columns ---"
$CLICKHOUSE_LOCAL -q "
CREATE TABLE messages (topic String, log_time DateTime64(3, 'UTC'), sequence UInt64, channel_metadata Map(LowCardinality(String), String), data String) ENGINE = Memory;
INSERT INTO messages FROM INFILE '$DATA_DIR/unchunked.mcap' FORMAT MCAP;
SELECT * EXCEPT data, if(topic = '/pose', hex(data), data) FROM messages ORDER BY log_time DESC LIMIT 2 FORMAT TSV"

echo "--- a file of another writer with padding in records, a file without messages ---"
$CLICKHOUSE_LOCAL -q "SELECT topic, toUnixTimestamp64Nano(log_time), sequence, hex(data), schema_name, channel_metadata FROM file('$DATA_DIR/padded.mcap', MCAP) LIMIT 2 FORMAT TSV"
$CLICKHOUSE_LOCAL -q "SELECT count() FROM file('$DATA_DIR/padded.mcap', MCAP) FORMAT TSV"
$CLICKHOUSE_LOCAL -q "SELECT count() FROM file('$DATA_DIR/empty.mcap', MCAP) FORMAT TSV"

echo "--- blocks are limited by rows and by bytes ---"
$CLICKHOUSE_LOCAL -q "SELECT blockSize() AS rows, count() FROM file('$DATA_DIR/zstd.mcap', MCAP) GROUP BY rows ORDER BY rows FORMAT TSV SETTINGS input_format_mcap_max_block_size = 8"
$CLICKHOUSE_LOCAL -q "SELECT blockSize() AS rows, count(), sum(length(data)) FROM file('$DATA_DIR/large_messages.mcap', MCAP) GROUP BY rows FORMAT TSV SETTINGS input_format_mcap_prefer_block_bytes = 262144"
$CLICKHOUSE_LOCAL -q "SELECT blockSize() AS rows, count() FROM file('$DATA_DIR/large_messages.mcap', MCAP, 'sequence UInt32') GROUP BY rows FORMAT TSV SETTINGS input_format_mcap_prefer_block_bytes = 262144"
# The value of a schema is stored in every row of a String column, and once per block in a LowCardinality column.
$CLICKHOUSE_LOCAL -q "SELECT blockSize() AS rows, count() FROM file('$DATA_DIR/zstd.mcap', MCAP, 'schema_data String') GROUP BY rows ORDER BY rows FORMAT TSV SETTINGS input_format_mcap_prefer_block_bytes = 100"
$CLICKHOUSE_LOCAL -q "SELECT blockSize() AS rows, count() FROM file('$DATA_DIR/zstd.mcap', MCAP, 'schema_data LowCardinality(String)') GROUP BY rows ORDER BY rows FORMAT TSV SETTINGS input_format_mcap_prefer_block_bytes = 100"

echo "--- errors ---"
function error()
{
    $CLICKHOUSE_LOCAL -q "$1" 2>&1 | grep -o -m1 -E 'THERE_IS_NO_COLUMN|CHECKSUM_DOESNT_MATCH|INCORRECT_DATA' || echo "no error"
}

error "SELECT payload FROM file('$DATA_DIR/zstd.mcap', MCAP, 'payload String')"
error "SELECT count() FROM file('$TMP_DIR/malformed/summary_start.mcap', MCAP)"
error "SELECT sum(length(data)) FROM file('$TMP_DIR/chunk_outside_of_data.mcap', MCAP)"
$CLICKHOUSE_LOCAL -q "SELECT sum(length(data)) FROM file('$TMP_DIR/chunk_outside_of_data.mcap', MCAP) FORMAT TSV SETTINGS input_format_allow_seeks = 0"
error "SELECT sum(length(data)) FROM file('$DATA_DIR/bad_crc.mcap', MCAP)"
$CLICKHOUSE_LOCAL -q "SELECT count(data) FROM file('$DATA_DIR/bad_crc.mcap', MCAP) FORMAT TSV SETTINGS input_format_mcap_verify_checksums = 0"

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
