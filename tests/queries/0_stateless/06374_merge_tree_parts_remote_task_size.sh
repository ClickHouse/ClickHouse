#!/usr/bin/env bash
# Tags: no-fasttest, no-object-storage, no-replicated-database, no-shared-merge-tree, no-random-merge-tree-settings, no-random-settings
# no-fasttest: an S3 disk
# no-random-settings: the test compares numbers of requests to S3, and the settings of reading and of the caches
# change them (with the page cache for object storage the later queries of the test read nothing from S3)
# no-shared-merge-tree: custom disk
# no-random-merge-tree-settings: the table function is given the granularity of the source table explicitly

# On a remote disk every read task of `mergeTreeParts` is a request of its own to the storage for every
# column, so the tasks of a part are sized in bytes of the columns to read
# (`merge_tree_min_bytes_per_task_for_remote_reading`), the way they are for a part of a table. The sizes of
# the columns come from the checksums of the part. Without that, every task was
# `merge_tree_min_read_task_size` marks, whatever the setting said.
#
# The number of requests depends on how the buffers read, so the test compares two reads of the same part
# with each other instead of with a number.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

S3_ROOT="http://localhost:11111/test/mtp_remote_task_size_${CLICKHOUSE_DATABASE}/"
S3_CREDENTIALS="access_key_id = 'test', secret_access_key = 'testtest'"
INDEX_GRANULARITY_BYTES=10485760

# 1563 granules of 64 rows, about 4 KiB of `payload` each.
${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS mtp_task_size;
    CREATE TABLE mtp_task_size (id UInt64, payload String) ENGINE = MergeTree ORDER BY id
    SETTINGS index_granularity = 64, index_granularity_bytes = ${INDEX_GRANULARITY_BYTES}, min_bytes_for_wide_part = 0;
    INSERT INTO mtp_task_size SELECT number, randomPrintableASCII(64) FROM numbers(100000) SETTINGS max_insert_threads = 1, max_block_size = 100000, min_insert_block_size_rows = 100000;
    OPTIMIZE TABLE mtp_task_size FINAL;"

PART=$(${CLICKHOUSE_CLIENT} --query "
    SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'mtp_task_size' AND active")
MARKS=$(${CLICKHOUSE_CLIENT} --query "
    SELECT marks FROM system.parts WHERE database = currentDatabase() AND table = 'mtp_task_size' AND active")

# A backup stores the files of a part as they are, so the part can be read from S3 by a disk with `plain` metadata.
${CLICKHOUSE_CLIENT} --query "
    BACKUP TABLE mtp_task_size TO S3('${S3_ROOT}backup', 'test', 'testtest') FORMAT Null"

PART_PATH="backup/data/${CLICKHOUSE_DATABASE}/mtp_task_size/${PART}/"

# read_part <query id> <the select list and the filter> <settings>
# The whole `payload` column has to be read: `length(payload)` would otherwise be read from the sizes of the strings
# alone (`optimize_functions_to_subcolumns`), and there would be too little to read for the tasks to differ.
function read_part()
{
    ${CLICKHOUSE_CLIENT} --query_id "$1" --query "
        SELECT $2 FROM mergeTreeParts(
            structure('id UInt64, payload String'),
            parts(Wide(path = '${PART_PATH}', marks_count = ${MARKS}, ranges = [(0, $((MARKS - 1)))], has_lightweight_delete = 0)),
            disk(type = s3, metadata_type = plain, endpoint = '${S3_ROOT}', ${S3_CREDENTIALS}),
            table_settings(index_granularity_bytes = ${INDEX_GRANULARITY_BYTES}, index_granularity = 64))
        $3
        SETTINGS max_threads = 1, optimize_functions_to_subcolumns = 0,
            use_page_cache_for_object_storage = 0, use_uncompressed_cache = 0,
            merge_tree_min_read_task_size = 8, merge_tree_use_const_size_tasks_for_remote_reading = 1,
            merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 0, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0, $4"
}

# The requests to S3 of the query with the given id.
function requests()
{
    ${CLICKHOUSE_CLIENT} --query "
        SELECT ProfileEvents['S3GetObject'] FROM system.query_log
        WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND query_id = '$1'"
}

echo "-- the tasks are as big as the setting says"
SMALL_ID="${CLICKHOUSE_DATABASE}_small_tasks"
BIG_ID="${CLICKHOUSE_DATABASE}_big_tasks"
read_part "${SMALL_ID}" "count(), sum(id), sum(length(payload))" "" "merge_tree_min_bytes_per_task_for_remote_reading = 1"
read_part "${BIG_ID}" "count(), sum(id), sum(length(payload))" "" "merge_tree_min_bytes_per_task_for_remote_reading = 4194304"

echo "-- with a PREWHERE, as big as its columns"
PREWHERE_ID="${CLICKHOUSE_DATABASE}_prewhere_columns"
ALL_ID="${CLICKHOUSE_DATABASE}_all_columns"
# 256 KiB of `id` is hundreds of granules, 256 KiB of both columns is a few tens.
read_part "${PREWHERE_ID}" "count(), sum(id), sum(length(payload))" "PREWHERE id % 1000 = 0" "merge_tree_min_bytes_per_task_for_remote_reading = 262144, merge_tree_determine_task_size_by_prewhere_columns = 1"
read_part "${ALL_ID}" "count(), sum(id), sum(length(payload))" "PREWHERE id % 1000 = 0" "merge_tree_min_bytes_per_task_for_remote_reading = 262144, merge_tree_determine_task_size_by_prewhere_columns = 0"

${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"

SMALL=$(requests "${SMALL_ID}")
BIG=$(requests "${BIG_ID}")
WITH_PREWHERE=$(requests "${PREWHERE_ID}")
WITH_ALL=$(requests "${ALL_ID}")

echo "-- 195 tasks of 8 granules make many times more requests than 3 tasks of 4 MiB"
if [[ -n "${SMALL}" && -n "${BIG}" && "${SMALL}" -gt $((BIG * 4)) ]]
then
    echo "OK"
else
    echo "FAIL: ${SMALL} requests with tasks of 8 granules, ${BIG} requests with tasks of 4 MiB"
fi

echo "-- tasks sized by both columns make more requests than tasks sized by the PREWHERE column"
if [[ -n "${WITH_PREWHERE}" && -n "${WITH_ALL}" && "${WITH_ALL}" -gt $((WITH_PREWHERE * 2)) ]]
then
    echo "OK"
else
    echo "FAIL: ${WITH_ALL} requests with tasks sized by all columns, ${WITH_PREWHERE} requests with tasks sized by the PREWHERE column"
fi

${CLICKHOUSE_CLIENT} --query "DROP TABLE mtp_task_size"
