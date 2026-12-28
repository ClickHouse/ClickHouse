#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A reader that needs only the beginning of a large ZSTD block of a wide part decompresses that block
# block by block instead of at once (`CompressedReadBufferFromFile::readBig` ->
# `ZstdIncrementalDecompressor::start`). `start` takes only a block that one ZSTD frame covers
# exactly; everything else it leaves to the one-shot decompression of `CompressionCodecZSTD`, see the
# comment at src/Compression/ZstdIncrementalDecompressor.cpp: "Several frames, skippable frames and
# trailing data are left to the one-shot decompression."
#
# A block whose ZSTD frame magic number is damaged is such a block, and the one-shot decompression
# then reports CANNOT_DECOMPRESS: the damage must not be answered with a part of the data. The damage
# is visible to the reader only with `checksum_on_read = 0`, which
# docs/reference/settings/session-settings/other.mdx documents as "Validate checksums on reading."

WORKING_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORKING_DIR}"
mkdir -p "${WORKING_DIR}"

READ_FIRST_ROW="SELECT n FROM t LIMIT 1
    SETTINGS max_block_size = 8192, max_threads = 1, use_uncompressed_cache = 0,
             local_filesystem_read_method = 'pread', merge_tree_min_rows_for_concurrent_read = 0"

# One wide part with one compressed block of exactly 512 KiB: reading the first granule of it leaves
# far more than `ZstdIncrementalDecompressor::max_block_size` (128 KiB) of the block unread, which is
# what makes the reader decompress it block by block. While the block is intact, the reader
# decompresses its beginning and hands out the first value.
${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}" --query "
    CREATE TABLE t (n UInt64 CODEC(ZSTD)) ENGINE = MergeTree ORDER BY tuple()
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
                 min_bytes_for_full_part_storage = 0, index_granularity = 8192,
                 index_granularity_bytes = 10485760, min_compress_block_size = 524288,
                 max_compress_block_size = 524288, replace_long_file_name_to_hash = 0,
                 ratio_of_defaults_for_sparse_serialization = 1.0;
    INSERT INTO t SELECT number + 1 FROM numbers(65536)
        SETTINGS max_threads = 1, max_insert_threads = 1, max_insert_block_size = 1048576;
    ${READ_FIRST_ROW};
"

# The block of the one column of the part is [16 bytes checksum][1 byte compression method]
# [4 bytes compressed size][4 bytes decompressed size][ZSTD frame], so the 4 bytes of the frame magic
# number start at offset 25. Damaging its first byte keeps every size and every mark of the part as it
# is, so the part still loads; only the frame is no longer a frame.
# `system.parts` names the directory of the part, so that the test does not depend on the storage
# layout of a `clickhouse-local` run; the part has one column and no skip index, so the one `.bin`
# file in that directory is the data of `n`.
PART_PATH=$(${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}" --query \
    "SELECT path FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active")
DATA_FILE=$(ls "${PART_PATH}"*.bin 2>/dev/null | head -1)
[ -n "${DATA_FILE}" ] || { echo "no data file of the part in '${PART_PATH}'"; exit 1; }
chmod u+w "${DATA_FILE}"
printf '\xff' | dd of="${DATA_FILE}" bs=1 seek=25 conv=notrunc status=none

${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}" --query "${READ_FIRST_ROW}, checksum_on_read = 0" 2>&1 \
    | grep -o -m1 -F 'CANNOT_DECOMPRESS'

rm -rf "${WORKING_DIR}"
