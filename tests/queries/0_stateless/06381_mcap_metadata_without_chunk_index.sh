#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"
TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
mkdir -p "$TMP_DIR"

# The index of the chunks of this file does not fit into the end of the file that the format reads first.
python3 "$DATA_DIR/write_long_recording.py" > "$TMP_DIR/long.mcap"

echo "=== a read without the chunks column gives the same values of the other columns ==="
# Without the column the format reads the groups of the summary section by their offsets, and with it the whole section.
for path in "$DATA_DIR"/{attachments,cli_zstd,padded,unchunked,no_summary,no_summary_offsets,partial_summary_offsets,empty,unused_channel}.mcap "$TMP_DIR/long.mcap"; do
    with_chunks=$($CLICKHOUSE_LOCAL -q "SELECT cityHash64(toString(tuple(* EXCEPT chunks))), length(chunks) FROM file('$path', MCAPMetadata) FORMAT TSV" | cut -f1)
    without_chunks=$($CLICKHOUSE_LOCAL -q "SELECT cityHash64(toString(tuple(* EXCEPT chunks))) FROM file('$path', MCAPMetadata) FORMAT TSV")
    if [ "$with_chunks" == "$without_chunks" ]; then
        echo "$(basename "$path"): equal"
    else
        echo "$(basename "$path"): $with_chunks with the chunks, $without_chunks without them"
    fi
done

echo "=== a file with many chunks ==="
$CLICKHOUSE_LOCAL -q "
    SELECT profile, library, num_messages, channels.topic, channels.num_messages, attachments.name, attachments.data_size, metadata
    FROM file('$TMP_DIR/long.mcap', MCAPMetadata) FORMAT TSV;
    SELECT length(chunks), arraySum(c -> c.uncompressed_size, chunks), arrayDistinct(chunks.channel_ids),
        chunks[1].offset, chunks[5000].offset, chunks[5000].length, toUnixTimestamp64Nano(chunks[5000].message_start_time)
    FROM file('$TMP_DIR/long.mcap', MCAPMetadata) FORMAT TSV"

echo "=== a Summary Offset record that refers to a place outside of the summary section ==="
$CLICKHOUSE_LOCAL -q "SELECT num_messages FROM file('$DATA_DIR/bad_summary_offset.mcap', MCAPMetadata)" 2>&1 | grep -o -m1 'INCORRECT_DATA'
# The whole summary section is read without the offsets of its groups.
$CLICKHOUSE_LOCAL -q "SELECT num_messages, length(chunks) FROM file('$DATA_DIR/bad_summary_offset.mcap', MCAPMetadata) FORMAT TSV"
