#!/usr/bin/env bash

# The memory of the codecs of `xz`, `bz2` and `gz` must be checked against the memory limit when it is allocated.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"

# Usage: write <file> <level> <number of partitions>
function write()
{
    $CLICKHOUSE_LOCAL --query "
        INSERT INTO FUNCTION file('$DATA_DIR/$1', TSV, 'x UInt64') PARTITION BY x
        SELECT number FROM numbers($3)
        SETTINGS max_memory_usage = 200000000, output_format_compression_level = $2, output_format_parallel_formatting = 0" 2>&1 \
        | grep -o -m1 'MEMORY_LIMIT_EXCEEDED'
}

echo "One xz encoder takes 675 MiB at the level 9"
write '{_partition_id}.xz' 9 1

echo "One bz2 encoder takes 8 MiB at the level 9"
write '{_partition_id}.bz2' 9 100

echo "One gz encoder takes 11 MiB at the level 12"
write '{_partition_id}.gz' 12 100

echo "One xz decoder takes 64 MiB, the size of the dictionary at the level 9"
python3 -c "import lzma; open('$DATA_DIR/read.xz', 'wb').write(lzma.compress(b'1\n', preset=9))"
$CLICKHOUSE_LOCAL --query "
    SELECT * FROM file('$DATA_DIR/read.xz', TSV, 'x UInt64') SETTINGS max_memory_usage = 30000000" 2>&1 \
    | grep -o -m1 'MEMORY_LIMIT_EXCEEDED'

rm -rf "$DATA_DIR"
