#!/usr/bin/env bash
# Tags: no-distributed-cache
# no-distributed-cache: the distributed cache takes the reads away from the filesystem caches.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An ordinary read stops in the middle of a segment of the outer cache. The segment keeps a reader that holds segments of
# the inner cache. Then a read with `use_reader_executor = 1` completes the segment and fills the same inner segments.
outer_cache="${CLICKHOUSE_TEST_UNIQUE_NAME}_outer"
inner_cache="${CLICKHOUSE_TEST_UNIQUE_NAME}_inner"
ordinary_query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_ordinary"

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS t_re_stacked;
    CREATE TABLE t_re_stacked (k UInt32, s String, v Int64) ENGINE = MergeTree ORDER BY k
    SETTINGS min_bytes_for_wide_part = 1000000000, index_granularity = 64,
        disk = disk(type = cache, name = '$outer_cache', path = '$outer_cache', max_size = '16Mi',
            max_file_segment_size = '256Ki', boundary_alignment = '8Ki', cache_on_write_operations = 0,
            disk = disk(type = cache, name = '$inner_cache', path = '$inner_cache', max_size = '16Mi',
                max_file_segment_size = '64Ki', boundary_alignment = '4Ki', cache_on_write_operations = 0,
                disk = 'local_disk'));
    INSERT INTO t_re_stacked
        SELECT number, arrayStringConcat(arrayMap(i -> hex(cityHash64(number, i)), range(number % 20))), number FROM numbers(10000);
"

function read_table()
{
    $CLICKHOUSE_CLIENT --max_threads 1 --enable_filesystem_cache 1 --read_from_filesystem_cache_if_exists_otherwise_bypass_cache 0 \
        --filesystem_cache_segments_batch_size 20 --remote_filesystem_read_method read \
        --use_uncompressed_cache 0 --use_columns_cache 0 --use_page_cache_for_disks_without_file_cache 0 \
        --use_page_cache_for_object_storage 0 --enable_parallel_replicas 0 "$@"
}

# This read sleeps after each block until it is killed.
read_table --use_reader_executor 0 --max_block_size 1 --query_id "$ordinary_query_id" \
    --query "SELECT sum(cityHash64(s)), sum(sleep(3)) FROM t_re_stacked" >/dev/null 2>&1 &

for _ in {1..300}
do
    partial=$($CLICKHOUSE_CLIENT --query "
        SELECT count() FROM system.filesystem_cache
        WHERE cache_name = '$outer_cache' AND state = 'PARTIALLY DOWNLOADED' AND size = 256 * 1024")
    [ "$partial" != 0 ] && break
    sleep 0.1
done
echo "partially downloaded segments: $partial"

read_table --use_reader_executor 1 --log_comment "${CLICKHOUSE_DATABASE}_executor" --query "SELECT sum(cityHash64(s)) FROM t_re_stacked"
read_table --use_reader_executor 0 --query "SELECT sum(cityHash64(s)) FROM t_re_stacked"

$CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = '$ordinary_query_id' SYNC FORMAT Null"
wait

$CLICKHOUSE_CLIENT --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT 'the executor fills the caches', sum(ProfileEvents['ReaderExecutorCachePopulateRequests']) > 0
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '${CLICKHOUSE_DATABASE}_executor';
    DROP TABLE t_re_stacked;
"
