#!/usr/bin/env bash
# Tags: long, no-fasttest, no-parallel, no-object-storage, no-random-settings, no-flaky-check
# min_bytes_for_full_part_storage = 0: the test checks the file segments of the separate files of a part,
# and on object storage a small part is in packed storage by default.
# Tag no-flaky-check: the test reads through the shared `s3_cache`, `local_cache` and `azure_cache` caches
# and expects exact cache hit/miss sequences. Repeated runs start while background merges of `test.hits_s3`
# are still writing through `s3_cache` with `cache_on_write_operations`, which fills the whole cache with
# non-releasable segments, so reads bypass the cache or re-download.

# set -x

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The test checks the filesystem cache, so the reads must not be served from the columns cache above it.
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --use_columns_cache=0"

for STORAGE_POLICY in 's3_cache' 'local_cache' 'azure_cache'; do
    echo "Using storage policy: $STORAGE_POLICY"

    $CLICKHOUSE_CLIENT --query "SYSTEM CLEAR FILESYSTEM CACHE"

    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS test_2242"
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS system.filesystem_cache_log"
    $CLICKHOUSE_CLIENT --query "CREATE TABLE test_2242 (key UInt32, value String) Engine=MergeTree() ORDER BY key SETTINGS storage_policy='$STORAGE_POLICY', min_bytes_for_wide_part = 10485760, compress_marks=false, compress_primary_key=false, serialization_info_version = 'basic', min_bytes_for_full_part_storage = 0"
    $CLICKHOUSE_CLIENT --query "SYSTEM STOP MERGES test_2242"
    $CLICKHOUSE_CLIENT --enable_filesystem_cache_on_write_operations=0 --enable_filesystem_cache_log=1 --query "INSERT INTO test_2242 SELECT number, toString(number) FROM numbers(100000)"

    $CLICKHOUSE_CLIENT --enable_filesystem_cache_on_write_operations=0 --enable_filesystem_cache_log=1 --query "SELECT 2242, '$STORAGE_POLICY', * FROM test_2242 FORMAT Null"
    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS filesystem_cache_log, query_log"
    # The end of the segment of the compressed data is not printed, because it depends on the version of the compression library.
    $CLICKHOUSE_CLIENT --query "SELECT file_segment_range.1, if(file_segment_range.2 < 100000, toString(file_segment_range.2), 'end_of_data'), read_type FROM system.filesystem_cache_log WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = (SELECT query_id from system.query_log where query LIKE '%SELECT 2242%$STORAGE_POLICY%' AND current_database = currentDatabase() AND type = 'QueryFinish' ORDER BY event_time desc LIMIT 1) ORDER BY file_segment_range, read_type"

    $CLICKHOUSE_CLIENT --enable_filesystem_cache_on_write_operations=0 --enable_filesystem_cache_log=1 --query "SELECT 2243, '$STORAGE_POLICY', * FROM test_2242 FORMAT Null"
    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS filesystem_cache_log, query_log"
    $CLICKHOUSE_CLIENT --query "SELECT file_segment_range.1, if(file_segment_range.2 < 100000, toString(file_segment_range.2), 'end_of_data'), read_type FROM system.filesystem_cache_log WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = (SELECT query_id from system.query_log where query LIKE '%SELECT 2243%$STORAGE_POLICY%' AND current_database = currentDatabase() AND type = 'QueryFinish' ORDER BY event_time desc LIMIT 1) ORDER BY file_segment_range, read_type"

done
