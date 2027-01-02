#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test
# no-msan: the Delta Lake kernel (Rust) is not built with MSan

# An inline deletion vector of a Delta Lake table (the storage type `i` of the section "Deletion Vectors"
# of https://github.com/delta-io/delta/blob/master/PROTOCOL.md) is a Z85 encoded portable 64-bit Roaring
# bitmap: the magic number 1681511377, the number of buckets, and for every bucket the high 32 bits of its
# values followed by a standard portable Roaring bitmap of their low 32 bits. The set bits are the positions
# of the deleted rows. The bitmaps below are written byte by byte: a vector that is not such a bitmap must
# be rejected as incorrect data, and a valid one must remove exactly the rows of its set bits.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE="${CLICKHOUSE_USER_FILES_UNIQUE}_inline_deletion_vector"
rm -rf "$BASE"
SCHEMA='{\"type\":\"struct\",\"fields\":[{\"name\":\"x\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}'

# write_table <name> <the Z85 encoded deletion vector> <its size in bytes>: a table of one data file
# whose `add` action carries the given inline deletion vector.
function write_table()
{
    mkdir -p "$BASE/$1/_delta_log"
    printf '%s\n' '{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}' \
        "{\"metaData\":{\"format\":{\"provider\":\"parquet\",\"options\":{}},\"id\":\"$1\",\"schemaString\":\"$SCHEMA\",\"partitionColumns\":[],\"configuration\":{}}}" \
        "{\"add\":{\"path\":\"a.parquet\",\"partitionValues\":{},\"size\":1,\"modificationTime\":0,\"dataChange\":true,\"deletionVector\":{\"storageType\":\"i\",\"pathOrInlineDv\":\"$2\",\"sizeInBytes\":$3,\"cardinality\":1}}}" \
        > "$BASE/$1/_delta_log/00000000000000000000.json"
}

# check <description> <name>: the name of the error code of a read of the table.
function check()
{
    echo -n "$1: "
    $CLICKHOUSE_CLIENT --enable_delta_lake_native_metadata_reader 1 \
        --query "SELECT count() FROM deltaLakeLocal('$BASE/$2') FORMAT Null" 2>&1 \
        | grep -o -m1 -F INCORRECT_DATA || echo 'no error INCORRECT_DATA'
}

# The magic number is `d1 d3 39 64` in the little-endian byte order, `^Bg9^` in Z85. The cookie of a
# Roaring bitmap with run containers is 12347, `3b 30`; a run is a first value and a length after it.
write_table truncated                '###00'                                         1
write_table wrong_magic              '00000'                                         4
write_table without_the_bucket_count '^Bg9^'                                         4
write_table without_the_high_bits    '^Bg9^0rr9100000'                               12
write_table not_a_roaring_bitmap     '^Bg9^0rr910000000000%nSc0'                     20
write_table unsorted_runs            '^Bg9^0rr910000000000j1{Tm0rr9200icc00005#0000' 35

check 'a vector shorter than the magic number'        truncated
check 'a wrong magic number'                          wrong_magic
check 'a vector without the number of buckets'        without_the_bucket_count
check 'a bucket without the high bits of its values'  without_the_high_bits
check 'a bucket that is not a Roaring bitmap'         not_a_roaring_bitmap
check 'a run container whose runs are not sorted'     unsorted_runs

# One bucket with the high bits 0 and a run container with the single value 1: the second row is deleted.
write_table valid '^Bg9^0rr910000000000j1{Tm0rr9100962#0000' 31
$CLICKHOUSE_CLIENT --query "SELECT number::Int32 AS x FROM numbers(3) FORMAT Parquet" > "$BASE/valid/a.parquet"
echo 'the rows that a valid vector keeps:'
$CLICKHOUSE_CLIENT --enable_delta_lake_native_metadata_reader 1 \
    --query "SELECT x FROM deltaLakeLocal('$BASE/valid') ORDER BY x"

rm -rf "$BASE"
