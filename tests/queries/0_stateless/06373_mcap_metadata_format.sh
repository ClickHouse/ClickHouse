#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"

echo "--- schema ---"
$CLICKHOUSE_LOCAL -q "DESCRIBE file('$DATA_DIR/attachments.mcap', MCAPMetadata) FORMAT TSVRaw SETTINGS print_pretty_type_names = 0" | cut -f1,2

echo "--- a file with chunks, attachments and a metadata record ---"
$CLICKHOUSE_LOCAL -q "SELECT * FROM file('$DATA_DIR/attachments.mcap', MCAPMetadata) FORMAT Vertical SETTINGS session_timezone = 'UTC'"

echo "--- files of other writers, without chunks, without a summary section, without messages ---"
for name in cli_zstd padded unchunked no_summary empty unused_channel; do
    echo "$name: $($CLICKHOUSE_LOCAL -q "
        SELECT library, num_messages, num_chunks, toUnixTimestamp64Nano(message_start_time), toUnixTimestamp64Nano(message_end_time),
            length(schemas), arrayMap(c -> (c.topic, c.num_messages), channels), length(chunks), length(attachments), length(metadata)
        FROM file('$DATA_DIR/$name.mcap', MCAPMetadata) FORMAT TSV")"
done

echo "--- one row per file ---"
$CLICKHOUSE_LOCAL -q "SELECT count() FROM file('$DATA_DIR/{attachments,unchunked,empty}.mcap', MCAPMetadata) FORMAT TSV"

echo "--- the chunks of a time range ---"
$CLICKHOUSE_LOCAL -q "
SELECT chunk.offset, chunk.length, chunk.compression, chunk.compressed_size, chunk.uncompressed_size, chunk.channel_ids
FROM file('$DATA_DIR/attachments.mcap', MCAPMetadata)
ARRAY JOIN chunks AS chunk
WHERE chunk.message_end_time >= '2026-01-01 00:00:00.010' AND chunk.message_start_time < '2026-01-01 00:00:00.020'
FORMAT TSV SETTINGS session_timezone = 'UTC'"

echo "--- a subset of tuple elements and other types ---"
$CLICKHOUSE_LOCAL -q "
SELECT * FROM file('$DATA_DIR/attachments.mcap', MCAPMetadata,
    'num_messages UInt64, channels Array(Tuple(topic LowCardinality(String), num_messages UInt32)), attachments Array(Tuple(name String, data_size UInt32))')
FORMAT TSV"

echo "--- errors ---"
function error()
{
    "$@" 2>&1 | grep -o -m1 -E 'THERE_IS_NO_COLUMN|NOT_IMPLEMENTED|INCORRECT_DATA' || echo "no error"
}

TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
mkdir -p "$TMP_DIR"

error $CLICKHOUSE_LOCAL -q "SELECT topics FROM file('$DATA_DIR/attachments.mcap', MCAPMetadata, 'topics Array(String)')"

# The input is a pipe, which does not support seek.
cat "$DATA_DIR/attachments.mcap" | error $CLICKHOUSE_LOCAL --input-format MCAPMetadata --structure 'num_messages Nullable(UInt64)' -q "SELECT * FROM table"

echo "not an MCAP file, but it is long enough to hold a Footer record" > "$TMP_DIR/text.mcap"
error $CLICKHOUSE_LOCAL -q "SELECT num_messages FROM file('$TMP_DIR/text.mcap', MCAPMetadata)"

# The file ends before the Footer record.
head -c 2000 "$DATA_DIR/attachments.mcap" > "$TMP_DIR/cut.mcap"
error $CLICKHOUSE_LOCAL -q "SELECT num_messages FROM file('$TMP_DIR/cut.mcap', MCAPMetadata)"

# The Footer record gives an offset of the summary section that is outside of the file.
cp "$DATA_DIR/attachments.mcap" "$TMP_DIR/offset.mcap"
size=$(stat -c %s "$TMP_DIR/offset.mcap")
printf '\xff\xff\xff\xff\xff\xff\xff\x7f' | dd of="$TMP_DIR/offset.mcap" bs=1 seek=$((size - 28)) conv=notrunc status=none
error $CLICKHOUSE_LOCAL -q "SELECT num_messages FROM file('$TMP_DIR/offset.mcap', MCAPMetadata)"
