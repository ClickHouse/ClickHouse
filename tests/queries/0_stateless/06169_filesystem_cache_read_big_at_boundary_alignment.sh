#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires S3

# Positional reads (`readBigAt`, used by the Parquet reader) through the filesystem cache use the read's
# `filesystem_cache_boundary_alignment`, which is 0 (no alignment) by default for table functions, instead of the
# `boundary_alignment` of the cache. A scan whose aligned footprint does not fit in the cache, but whose read
# bytes do, is then served from the cache on repetition.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The reads go through the distributed cache by default where it is enabled, but the test checks the reads of this server.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --table_engine_read_through_distributed_cache 0"

# The cache is private to this database, so no other test evicts from it.
CACHE="${CLICKHOUSE_DATABASE}_06169"
RUN_ID="${CLICKHOUSE_DATABASE}_06169_$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE cache_holder (x UInt8) ENGINE = MergeTree ORDER BY x
    SETTINGS disk = disk(type = cache, name = '$CACHE', path = '$CACHE/', max_size = '4Mi', max_file_segment_size = '1Mi',
        boundary_alignment = '1Mi', disk = 's3_disk')
"

# 16 row groups: a small column chunk of `a` followed by ~1.5 MiB of `pad`, so the chunks of `a` are in different 1 MiB
# windows. The file names are unique per run, so their cache keys are fresh.
for name in exact aligned; do
    $CLICKHOUSE_CLIENT -q "
        INSERT INTO FUNCTION s3(s3_conn, filename = '${RUN_ID}_${name}.parquet', format = Parquet)
        SELECT toUInt8(number % 7) AS a, randomString(256) AS pad FROM numbers(16 * 6000)
        SETTINGS s3_truncate_on_insert = 1, output_format_parquet_row_group_size = 6000,
            output_format_parquet_row_group_size_bytes = 536870912, output_format_parquet_compression_method = 'none',
            output_format_parquet_write_page_index = 0, output_format_parquet_write_bloom_filter = 0
    "
done

function scan()
{
    local name=$1
    local run=$2
    local extra=$3
    $CLICKHOUSE_CLIENT --query_id "${RUN_ID}_${name}_${run}" -q "
        SELECT sum(a) FROM s3(s3_conn, filename = '${RUN_ID}_${name}.parquet', format = Parquet, structure = 'a UInt8, pad String')
        SETTINGS filesystem_cache_name = '$CACHE', enable_filesystem_cache = 1,
            read_from_filesystem_cache_if_exists_otherwise_bypass_cache = 0, max_threads = 1, max_download_threads = 1,
            remote_read_min_bytes_for_seek = 65536, enable_parallel_replicas = 0, use_parquet_metadata_cache = 0,
            use_columns_cache = 0 $extra"
}

# The chunks of `a` and the footer fit in the cache, so the second scan reads nothing from S3.
scan exact 1
scan exact 2
# With 1 MiB alignment every chunk of `a` occupies a 1 MiB window, 16 MiB in total, so the cache evicts the windows of
# the first row groups before the second scan reads them again.
scan aligned 1 ", filesystem_cache_boundary_alignment = 1048576"
scan aligned 2 ", filesystem_cache_boundary_alignment = 1048576"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"

function events()
{
    local name=$1
    local columns=$2
    $CLICKHOUSE_CLIENT -q "
        SELECT '$name', $columns
        FROM system.query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
            AND query_id = '${RUN_ID}_${name}'"
}

# Exact ranges download nothing before the requested range.
events exact_1 "ProfileEvents['CachedReadBufferPredownloadedFromSourceBytes'] = 0"
# The second exact scan is served from the cache.
events exact_2 "ProfileEvents['CachedReadBufferReadFromSourceBytes'] = 0, ProfileEvents['CachedReadBufferReadFromCacheBytes'] > 0"
# The second aligned scan reads from S3 again.
events aligned_2 "ProfileEvents['CachedReadBufferReadFromSourceBytes'] > 0"
