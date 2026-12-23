#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"

function error()
{
    $CLICKHOUSE_LOCAL -q "$1" 2>&1 | grep -o -m1 -E 'INCORRECT_DATA' || echo "no error"
}

echo "=== a read without the chunks column gives the same values of the other columns ==="
# Without the column the format reads the groups of the summary section by their offsets, and with it the whole section.
for name in attachments cli_zstd padded unchunked no_summary empty unused_schema repeated_channel large_messages ros2; do
    with_chunks=$($CLICKHOUSE_LOCAL -q "SELECT cityHash64(toString(tuple(* EXCEPT chunks))), length(chunks) FROM file('$DATA_DIR/$name.mcap', MCAPMetadata) FORMAT TSV" | cut -f1)
    without_chunks=$($CLICKHOUSE_LOCAL -q "SELECT cityHash64(toString(tuple(* EXCEPT chunks))) FROM file('$DATA_DIR/$name.mcap', MCAPMetadata) FORMAT TSV")
    if [ "$with_chunks" == "$without_chunks" ]; then
        echo "$name: equal"
    else
        echo "$name: $with_chunks with the chunks, $without_chunks without them"
    fi
done

echo "=== the chunks of a file with many chunks ==="
$CLICKHOUSE_LOCAL -q "
    SELECT length(chunks), arraySum(c -> c.uncompressed_size, chunks), arrayUniq(arrayFlatten(arrayMap(c -> c.channel_ids, chunks))),
        arrayDistinct(arrayMap(c -> c.compression, chunks))
    FROM file('$DATA_DIR/cli_zstd.mcap', MCAPMetadata) FORMAT TSV"

echo "=== a Summary Offset record that refers to a place outside of the summary section ==="
error "SELECT num_messages FROM file('$DATA_DIR/bad_summary_offset.mcap', MCAPMetadata)"
error "SELECT count() FROM file('$DATA_DIR/bad_summary_offset.mcap', MCAP)"
# The whole summary section is read without the offsets of its groups.
$CLICKHOUSE_LOCAL -q "SELECT num_messages, length(chunks) FROM file('$DATA_DIR/bad_summary_offset.mcap', MCAPMetadata) FORMAT TSV"
