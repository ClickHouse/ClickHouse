#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./cache.lib
. "$CUR_DIR"/cache.lib

set -e -o pipefail

CACHE_NAME='local_disk_cached'
READ_SETTINGS="use_statistics_for_min_max_aggregation = 0, use_statistics_for_sum_avg_aggregation = 0, use_columns_cache = 0, use_uncompressed_cache = 0"
READ_CACHED="$READ_SETTINGS, enable_filesystem_cache = 1, read_from_filesystem_cache_if_exists_otherwise_bypass_cache = 0"
READ_UNCACHED="$READ_SETTINGS, enable_filesystem_cache = 0"

# Regression coverage for checksum-mismatch errors (`CachedOnDiskReadBufferFromFile`)
# seen when a local disk uses the filesystem cache under concurrent, overlapping
# range reads of a big part: subset (granule-seek) reads populate segments
# partially, readers are dropped mid-segment, and merges run in parallel.
# Compare cached results with uncached reads and verify the source part separately.

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t_seek SYNC"
drop_filesystem_cache $CACHE_NAME

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t_seek (x UInt64, a Array(UInt64) CODEC(NONE), b Array(UInt64) CODEC(NONE))
    ENGINE = MergeTree ORDER BY x
    SETTINGS disk = '$CACHE_NAME', min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0, check_part_use_direct_io = 1"
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES t_seek"
# Each array spans several 1 MiB cache segments.
${CLICKHOUSE_CLIENT} --query "INSERT INTO t_seek
    SELECT number,
           arrayMap(i -> (i + number) % 1000, range(16)),
           arrayMap(i -> (i * 3 + number) % 997, range(16))
    FROM numbers(120000)"
${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES t_seek"

function agg_query()
{
    echo "SELECT count(), sum(arraySum(a)), sum(arraySum(b)) FROM t_seek SETTINGS $READ_CACHED"
}

echo 'Expected result without cache'
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(arraySum(a)), sum(arraySum(b)) FROM t_seek SETTINGS $READ_UNCACHED"

echo 'Subset reads prime only some granules and segments'
for range in 'x < 10000' 'x >= 30000 AND x < 45000' 'x >= 90000'; do
    ${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(arraySum(a)) FROM t_seek WHERE $range SETTINGS $READ_CACHED" > /dev/null
done
${CLICKHOUSE_CLIENT} --query "SELECT count() > 0 FROM system.filesystem_cache WHERE cache_name = '$CACHE_NAME'"

echo 'Full read after partial population'
${CLICKHOUSE_CLIENT} --query "$(agg_query)"

echo 'Cancelled queries in the middle of segment downloads'
drop_filesystem_cache "$CACHE_NAME"
# Interrupt a cold read after the first block, independently of the speed of the machine.
qid="partial_local_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} --query_id="$qid" --query "SELECT a FROM t_seek FORMAT Null SETTINGS $READ_CACHED,
    max_threads = 1, max_block_size = 128, max_result_rows = 1, result_overflow_mode = 'throw'; -- { serverError TOO_MANY_ROWS_OR_BYTES }"
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "
    SELECT ProfileEvents['CachedReadBufferCacheWriteBytes'] > 0
    FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '$qid' AND type = 'ExceptionWhileProcessing'
    ORDER BY event_time_microseconds DESC LIMIT 1"
for _ in 1 2 3 4; do
    ${CLICKHOUSE_CLIENT} --query "$(agg_query), max_execution_time = 0.01" > /dev/null 2>&1 &
done
wait

echo 'Concurrent overlapping reads and a merge'
queries=(
    'SELECT count(), sum(arraySum(a)), sum(arraySum(b)) FROM t_seek'
    'SELECT count(), sum(arraySum(a)) FROM t_seek WHERE x < 60000'
    'SELECT count(), sum(arraySum(b)) FROM t_seek WHERE x >= 40000'
)
expected=()
for query in "${queries[@]}"; do
    expected+=("$(${CLICKHOUSE_CLIENT} --query "$query SETTINGS $READ_UNCACHED")")
done
pids=()
for i in {0..7}; do
    index=$((i % 3))
    (
        result=$(${CLICKHOUSE_CLIENT} --query "${queries[index]} SETTINGS $READ_CACHED")
        [[ "$result" == "${expected[index]}" ]]
    ) &
    pids+=("$!")
done
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE t_seek FINAL" > /dev/null &
pids+=("$!")
failed=0
for pid in "${pids[@]}"; do
    wait "$pid" || failed=1
done
(( failed == 0 ))
${CLICKHOUSE_CLIENT} --query "$(agg_query)"

echo 'Part data passes checksum verification after cached reads'
${CLICKHOUSE_CLIENT} --query_id="check_local_${CLICKHOUSE_DATABASE}" --query "CHECK TABLE t_seek SETTINGS $READ_CACHED, check_query_single_value_result = 1"
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "
    SELECT ProfileEvents['CachedReadBufferReadFromCacheHits'] = 0
       AND ProfileEvents['CachedReadBufferReadFromCacheMisses'] = 0
       AND (splitByChar(' ', getOSKernelVersion())[1] NOT IN ('Linux', 'FreeBSD')
            OR (ProfileEvents['CreatedReadBufferDirectIO'] + ProfileEvents['CreatedReadBufferDirectIOFailed'] > 0
                AND ProfileEvents['CreatedReadBufferOrdinary'] = ProfileEvents['CreatedReadBufferDirectIOFailed']))
    FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = 'check_local_${CLICKHOUSE_DATABASE}' AND type = 'QueryFinish'
    ORDER BY event_time_microseconds DESC LIMIT 1"

echo 'Compact part multi-column seek reads and ReplacingMergeTree merge'
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t_compact_seek SYNC"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t_compact_seek
    (
        id UInt64,
        c1 String,
        c2 String,
        c3 UInt64,
        c4 String,
        c5 UInt64,
        is_deleted UInt8,
        version UInt64
    )
    ENGINE = ReplacingMergeTree(version, is_deleted)
    ORDER BY id
    SETTINGS disk = '$CACHE_NAME', min_bytes_for_wide_part = 100000000"
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES t_compact_seek"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO t_compact_seek
    SELECT
        number,
        repeat('a', (number % 50) + 10),
        repeat('b', (number % 70) + 20),
        number * 11,
        repeat('c', (number % 90) + 30),
        number * 13,
        0,
        1
    FROM numbers(5000)"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO t_compact_seek
    SELECT
        number,
        repeat('d', (number % 50) + 10),
        repeat('e', (number % 70) + 20),
        number * 17,
        repeat('f', (number % 90) + 30),
        number * 19,
        number % 2,
        2
    FROM numbers(2500)"
# Read non-adjacent columns from the compact parts (`MergeTreeReaderCompactSingleBuffer` seeks across column stripes on one buffer).
${CLICKHOUSE_CLIENT} --query "SELECT sum(id + is_deleted + version), sum(length(c1) + length(c4)) FROM t_compact_seek SETTINGS $READ_UNCACHED"
${CLICKHOUSE_CLIENT} --query "SELECT sum(id + is_deleted + version), sum(length(c1) + length(c4)) FROM t_compact_seek SETTINGS $READ_CACHED"
${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES t_compact_seek"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE t_compact_seek FINAL SETTINGS $READ_CACHED"
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(id + c5) FROM t_compact_seek FINAL SETTINGS $READ_CACHED"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t_compact_seek SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE t_seek SYNC"
drop_filesystem_cache $CACHE_NAME
