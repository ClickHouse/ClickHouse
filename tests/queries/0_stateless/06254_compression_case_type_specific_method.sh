#!/usr/bin/env bash

# A `<compression>` `<case>` whose `<method>` applies only to some data types is used for the columns of those types.
# The other columns, statistics and skip indices use the codec chosen without that case.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir/merge" "$dir/merge_uint" "$dir/fpc" "$dir/two_cases" "$dir/nested" "$dir/zstd_last" "$dir/many_cases"

settings="min_bytes_for_wide_part = 0, enable_adaptive_codec_selection = 0, ratio_of_defaults_for_sparse_serialization = 1, serialization_info_version = 'with_types', string_serialization_version = 'with_size_stream', nullable_serialization_version = 'basic', auto_statistics_types = 'basic, uniq_v2', auto_statistics_assume_floats_distinct = 0"

# An insert of 10 rows is at most 260 bytes, the merge of three such parts at least 1600 bytes: only the merge matches.
function merge_with_t64_case()
{
    local path=$1
    local columns=$2
    local values=$3
    $CLICKHOUSE_LOCAL --path "$path" --query "
        CREATE TABLE t (${columns}, INDEX idx_i i TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple()
        SETTINGS ${settings}, packed_skip_index_max_bytes = 0;
        SYSTEM STOP MERGES t;
        INSERT INTO t SELECT ${values} FROM numbers(10);
        INSERT INTO t SELECT ${values} FROM numbers(10, 10);
        INSERT INTO t SELECT ${values} FROM numbers(20, 10);
        SELECT name, default_compression_codec FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active ORDER BY name;
        SYSTEM START MERGES t;
        OPTIMIZE TABLE t FINAL;
        SELECT name, default_compression_codec FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active ORDER BY name;
        SELECT column, substream, mapKeys(codec_block_counts) FROM mergeTreeCodecBlockCounts(currentDatabase(), t) ORDER BY column, substream;
        SELECT count(), sum(i) FROM t;
        SELECT count() FROM t WHERE i = 5 SETTINGS force_data_skipping_indices = 'idx_i';
    " -- --compression=1 --compression.case.min_part_size=700 --compression.case.method=T64

    # A new process without the case: the statistics are read from disk and the part codec from its file.
    $CLICKHOUSE_LOCAL --path "$path" --query "
        SELECT name, default_compression_codec FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
        SELECT column, estimates.min, estimates.max, estimates.cardinality FROM system.parts_columns
        WHERE database = currentDatabase() AND table = 't' AND active ORDER BY column;
        SELECT count() FROM t WHERE i = 5 SETTINGS force_data_skipping_indices = 'idx_i';
    "

    # The skip index is a file of its own (packed_skip_index_max_bytes = 0), with a hashed name on a case-insensitive filesystem.
    local part_path
    part_path=$($CLICKHOUSE_LOCAL --path "$path" --query "SELECT path FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active")
    $CLICKHOUSE_COMPRESSOR --stat < "${part_path%/}"/*.idx2 | cut -f1 | sort -u
    # statistics.packed: UInt8 version, UInt64 number of files, (name, offset, size) per file, then the files back to back.
    $CLICKHOUSE_LOCAL --query "
        SELECT substring(raw_blob, reinterpretAsUInt64(substring(raw_blob, 11 + reinterpretAsUInt8(substring(raw_blob, 10, 1)), 8)) + 1)
        FROM file('${part_path%/}/statistics.packed', RawBLOB)
        FORMAT RawBLOB" | $CLICKHOUSE_COMPRESSOR --stat | cut -f1 | sort -u
}

echo '-- T64 case that first matches on a merge'
merge_with_t64_case "$dir/merge" "i UInt64, f Float64, s String" "number, number / 4, toString(number)"

echo '-- T64 case that first matches on a merge, only columns of a type T64 applies to'
merge_with_t64_case "$dir/merge_uint" "i UInt64" "number"

echo '-- FPC case'
$CLICKHOUSE_LOCAL --path "$dir/fpc" --query "
    CREATE TABLE compact (s String) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO compact VALUES ('test');
    SELECT s FROM compact;
    CREATE TABLE wide (f Float64, s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS ${settings};
    INSERT INTO wide SELECT number / 4, toString(number) FROM numbers(10);
    SELECT table, default_compression_codec FROM system.parts WHERE database = currentDatabase() AND active ORDER BY table;
    SELECT column, substream, mapKeys(codec_block_counts) FROM mergeTreeCodecBlockCounts(currentDatabase(), wide) ORDER BY column, substream;
    SELECT count(), sum(f), sum(length(s)) FROM wide;
" -- --compression=1 --compression.case.method=FPC

echo '-- FPC case after a zstd case: the other columns use the codec of the zstd case'
$CLICKHOUSE_LOCAL --path "$dir/two_cases" --query "
    CREATE TABLE t (f Float64, s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS ${settings};
    INSERT INTO t SELECT number / 4, toString(number) FROM numbers(10);
    SELECT default_compression_codec FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
    SELECT column, substream, mapKeys(codec_block_counts) FROM mergeTreeCodecBlockCounts(currentDatabase(), t) ORDER BY column, substream;
    SELECT count(), sum(f), sum(length(s)) FROM t;
" -- --compression=1 --compression.case.method=zstd --compression.case.level=1 --compression.case[1].method=FPC

echo '-- T64 case then FPC case: each column uses the last matching case that applies to its type'
$CLICKHOUSE_LOCAL --path "$dir/nested" --query "
    CREATE TABLE t (i UInt32, f Float64, s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS ${settings};
    INSERT INTO t SELECT number, number / 4, toString(number) FROM numbers(10);
    SELECT default_compression_codec FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
    SELECT column, substream, mapKeys(codec_block_counts) FROM mergeTreeCodecBlockCounts(currentDatabase(), t) ORDER BY column, substream;
" -- --compression=1 --compression.case.method=T64 --compression.case[1].method=FPC
$CLICKHOUSE_LOCAL --path "$dir/nested" --query "
    SELECT default_compression_codec FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
    SELECT count(), sum(i), sum(f), sum(length(s)) FROM t;
"

echo '-- FPC case then zstd case: the zstd case is used for every column'
$CLICKHOUSE_LOCAL --path "$dir/zstd_last" --query "
    CREATE TABLE t (f Float64, s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS ${settings};
    INSERT INTO t SELECT number / 4, toString(number) FROM numbers(10);
    SELECT default_compression_codec FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
    SELECT column, substream, mapKeys(codec_block_counts) FROM mergeTreeCodecBlockCounts(currentDatabase(), t) ORDER BY column, substream;
" -- --compression=1 --compression.case.method=FPC --compression.case[1].method=zstd --compression.case[1].level=1

echo '-- 512 matching Delta cases: one FirstApplicable, and the part is loaded after a restart'
many_cases=(--compression=1 --compression.case.method=Delta)
for i in {1..511}; do
    many_cases+=("--compression.case[$i].method=Delta")
done
$CLICKHOUSE_LOCAL --path "$dir/many_cases" --query "
    CREATE TABLE t (x Int64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t VALUES (1);
    SELECT countSubstrings(default_compression_codec, 'FirstApplicable'), countSubstrings(default_compression_codec, 'Delta'),
        endsWith(default_compression_codec, 'Delta, LZ4)')
    FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
" -- "${many_cases[@]}"
$CLICKHOUSE_LOCAL --path "$dir/many_cases" --query "
    SELECT count(), sum(x) FROM t;
    SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't';
" -- "${many_cases[@]}"
# The method byte of the first block of the part and its first payload byte, which is the width of `Delta`.
part_path=$($CLICKHOUSE_LOCAL --path "$dir/many_cases" --query "SELECT path FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active")
$CLICKHOUSE_LOCAL --query "
    SELECT reinterpretAsUInt8(substring(raw_blob, 17, 1)), reinterpretAsUInt8(substring(raw_blob, 26, 1))
    FROM file('${part_path%/}/*.bin', RawBLOB)"

rm -rf "$dir"
