#!/usr/bin/env bash
# The source of the `Distributed` format reads the header and the first block of a batch when it is created.
# `engine_file_skip_failed_data_files` skips a batch that is broken there, as with the other formats.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR=${CLICKHOUSE_USER_FILES_UNIQUE:?}

cleanup() {
    rm -rf "$DATA_DIR"
}
trap cleanup EXIT

mkdir -p "$DATA_DIR"

# A batch with one row, `a = 1`: the signature (5 bytes), the header with its size (4 bytes), the checksum of the
# header (16 bytes) and a compressed block.
$CLICKHOUSE_LOCAL -q "
    SELECT unhex('ceb5fbd70c030000005db741b8b66686c7315dbb41d3a240f5e7d66fe8de76d6650553ea6c188012b8821a0000000f000000f000010101610655496e74333201000000')
    FORMAT RawBLOB" > "$DATA_DIR/good1.bin"
cp "$DATA_DIR/good1.bin" "$DATA_DIR/good2.bin"

: > "$DATA_DIR/empty.bin"
head -c 5 "$DATA_DIR/good1.bin" > "$DATA_DIR/truncated_header.bin"
head -c 25 "$DATA_DIR/good1.bin" > "$DATA_DIR/no_blocks.bin"
head -c 45 "$DATA_DIR/good1.bin" > "$DATA_DIR/truncated_block.bin"
echo 'this is not a batch of a Distributed table' > "$DATA_DIR/signature.bin"
{ head -c 9 "$DATA_DIR/good1.bin"; printf 'XXXXXXXXXXXXXXXX'; tail -c +26 "$DATA_DIR/good1.bin"; } > "$DATA_DIR/checksum.bin"

for broken in empty truncated_header no_blocks truncated_block signature checksum; do
    echo "$broken"
    QUERY="SELECT sum(a) FROM file(['$DATA_DIR/good1.bin', '$DATA_DIR/$broken.bin', '$DATA_DIR/good2.bin'], Distributed, 'a UInt32')"
    $CLICKHOUSE_CLIENT -q "$QUERY SETTINGS engine_file_skip_failed_data_files = 0, max_threads = 1" 2>&1 | grep -o -m1 -E '\([A-Z_]+\)' | tail -1
    # Every skipped file is logged with a warning, so silence server logs.
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "$QUERY SETTINGS engine_file_skip_failed_data_files = 1, max_threads = 1" 2>&1
done
