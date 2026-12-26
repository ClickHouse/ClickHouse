#!/usr/bin/env bash
# Tags: no-distributed-cache, no-random-detach
# no-distributed-cache: the distributed cache takes the reads away from the filesystem cache tier of the `ReaderExecutor`.
# no-random-detach: the test checks the state of the filesystem cache, which the reattachment changes.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `use_reader_executor = 1`, a read through a filesystem cache asks the cache for its whole look-ahead
# (16 MiB) at once. The new file segments must still stay within one cell: the smallest multiple of the
# alignment that is at least 4 MiB. x.bin of the part is about 22.9 MiB, i.e. six cells of 4 MiB.
cache_name="cache_re_alignment_${CLICKHOUSE_DATABASE}"

read_settings=(
    --use_reader_executor 1
    --remote_filesystem_read_method read
    --remote_filesystem_read_prefetch 0
    --allow_prefetched_read_pool_for_remote_filesystem 0
    --enable_filesystem_cache 1
    --read_from_filesystem_cache_if_exists_otherwise_bypass_cache 0
    --filesystem_cache_allow_background_download 0
    --reader_executor_window_size 8388608
    --reader_executor_plan_look_ahead 16777216
    --use_uncompressed_cache 0
    --use_columns_cache 0
    --use_page_cache_for_disks_without_file_cache 0
    --use_page_cache_for_object_storage 0
    --use_statistics_for_sum_avg_aggregation 0
    --enable_parallel_replicas 0
)

# `prewarm_mark_cache = 0`: the cold read then loads the marks through the cache, so the warm read does not
# need the source for them even after the shared mark cache evicts them.
$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS t_re_alignment;
    CREATE TABLE t_re_alignment (x UInt64 CODEC(NONE)) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 8192,
        index_granularity_bytes = '10Mi', min_compress_block_size = 65536, max_compress_block_size = 1048576,
        prewarm_mark_cache = 0,
        disk = disk(type = cache, name = '$cache_name', path = '$cache_name/', max_size = '1Gi',
            max_file_segment_size = '32Mi', boundary_alignment = '4Mi', background_download_threads = 0,
            keep_free_space_size_ratio = 0, keep_free_space_elements_ratio = 0, load_metadata_asynchronously = 0,
            disk = 'local_disk');
    INSERT INTO t_re_alignment SELECT cityHash64(number) FROM numbers(3000000);
    OPTIMIZE TABLE t_re_alignment FINAL;
    SYSTEM STOP MERGES t_re_alignment;
"

function read_table()
{
    local name=$1
    shift
    $CLICKHOUSE_CLIENT "${read_settings[@]}" "$@" --log_comment "${CLICKHOUSE_DATABASE}_${name}" --query "
        SELECT sum(x) = (SELECT sum(cityHash64(number)) FROM numbers(3000000)) AS sum_ok FROM t_re_alignment FORMAT TSKV"
}

# Whether the cache holds at least `min_segments` segments and none of them crosses a multiple of `cell`.
function check()
{
    local cell=$1 min_segments=$2 extra=${3:-}
    $CLICKHOUSE_CLIENT --query "
        SELECT count() >= $min_segments AS many,
            countIf(intDiv(file_segment_range_begin, $cell) != intDiv(file_segment_range_end, $cell)) = 0 AS no_crossing $extra
        FROM system.filesystem_cache WHERE cache_name = '$cache_name'
        FORMAT TSKV"
}

echo "1. cold"
$CLICKHOUSE_CLIENT --query "SYSTEM DROP FILESYSTEM CACHE '$cache_name'"
read_table cold --max_threads 1
check 4194304 6

echo "1. warm"
read_table warm --max_threads 1
check 4194304 6

echo "2. large_alignment"
$CLICKHOUSE_CLIENT --query "SYSTEM DROP FILESYSTEM CACHE '$cache_name'"
read_table large_alignment --max_threads 1 --filesystem_cache_boundary_alignment 8388608
check 8388608 3 ", max(size) > 4194304 AS cell_follows_alignment"

echo "3. small_alignment"
$CLICKHOUSE_CLIENT --query "SYSTEM DROP FILESYSTEM CACHE '$cache_name'"
read_table small_alignment --max_threads 1 --filesystem_cache_boundary_alignment 1024
check 4194304 6 ", count() <= 12 AS bounded"

echo "4. readers"
$CLICKHOUSE_CLIENT --query "SYSTEM DROP FILESYSTEM CACHE '$cache_name'"
read_table readers --max_threads 4
check 4194304 6

# Every read went through the executor and read from the source, except the warm one.
$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT --query "
    SELECT replaceOne(log_comment, '${CLICKHOUSE_DATABASE}_', '') AS name,
        ProfileEvents['ReaderExecutorBytesFromSource'] > 0 AS from_source
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, '${CLICKHOUSE_DATABASE}_')
    ORDER BY event_time_microseconds
    FORMAT TSKV"

$CLICKHOUSE_CLIENT --query "DROP TABLE t_re_alignment"
