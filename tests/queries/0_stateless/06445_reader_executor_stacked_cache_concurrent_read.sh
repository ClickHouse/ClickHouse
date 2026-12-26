#!/usr/bin/env bash
# Tags: no-distributed-cache
# no-distributed-cache: the distributed cache takes the reads away from the filesystem caches.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A read with `use_reader_executor = 1` and an ordinary read fill the same segments of a cache over a cache at the
# same time. The part is larger than both caches, so the reads also evict the segments of each other.
outer_cache="${CLICKHOUSE_TEST_UNIQUE_NAME}_outer"
inner_cache="${CLICKHOUSE_TEST_UNIQUE_NAME}_inner"
iterations=15

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS t_re_stacked;
    CREATE TABLE t_re_stacked (k UInt32, s String, v Int64) ENGINE = MergeTree ORDER BY k
    SETTINGS min_bytes_for_wide_part = 1000000000, index_granularity = 64,
        disk = disk(type = cache, name = '$outer_cache', path = '$outer_cache', max_size = '4Mi',
            max_file_segment_size = '256Ki', boundary_alignment = '8Ki', cache_policy = 'LRU',
            cache_on_write_operations = 1, background_download_threads = 2,
            disk = disk(type = cache, name = '$inner_cache', path = '$inner_cache', max_size = '1Mi',
                max_file_segment_size = '64Ki', boundary_alignment = '4Ki', cache_policy = 'LRU',
                cache_on_write_operations = 1, background_download_threads = 0,
                disk = 'local_disk'));
    INSERT INTO t_re_stacked
        SELECT number, arrayStringConcat(arrayMap(i -> hex(cityHash64(number, i)), range(number % 20))), number FROM numbers(150000);
"

function read_table()
{
    $CLICKHOUSE_CLIENT --max_threads 1 --enable_filesystem_cache 1 --read_from_filesystem_cache_if_exists_otherwise_bypass_cache 0 \
        --use_uncompressed_cache 0 --use_columns_cache 0 --use_page_cache_for_disks_without_file_cache 0 \
        --use_page_cache_for_object_storage 0 --enable_parallel_replicas 0 "$@" \
        --query "SELECT sum(length(s)) FROM t_re_stacked"
}

# The number of reads with each result.
for _ in $(seq $iterations)
do
    $CLICKHOUSE_CLIENT --query "SYSTEM DROP FILESYSTEM CACHE '$outer_cache'; SYSTEM DROP FILESYSTEM CACHE '$inner_cache'"
    read_table --use_reader_executor 1 --remote_filesystem_read_method read --log_comment "${CLICKHOUSE_DATABASE}_executor" &
    read_table --use_reader_executor 0 &
    wait
done | sort | uniq -c | awk '{ print $1, $2 }'

$CLICKHOUSE_CLIENT --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT 'the executor fills the caches', sum(ProfileEvents['ReaderExecutorCachePopulateRequests']) > 0
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '${CLICKHOUSE_DATABASE}_executor';
    DROP TABLE t_re_stacked;
"
