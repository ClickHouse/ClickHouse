#!/usr/bin/env bash

# The columns cache for a Parquet file, where PREWHERE does not run in the row groups whose statistics show that
# every row passes it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"
FILE_PATH="${USER_FILES_PATH}/${FILE}"

# Four row groups of 10000 rows. `k` is the row number.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('${FILE}', Parquet)
    SELECT number AS k, intHash32(number) % 1000 AS v FROM numbers(40000)
    SETTINGS output_format_parquet_row_group_size = 10000, output_format_parquet_row_group_size_bytes = 536870912,
        max_block_size = 10000, max_threads = 1, engine_file_truncate_on_insert = 1"
# Only a file that has not been modified for a few seconds is cached.
touch -d "1 minute ago" "${FILE_PATH}"

SETTINGS="use_query_condition_cache = 0, input_format_parquet_filter_push_down = 1,
    input_format_parquet_skip_prewhere_for_matching_row_groups = 1,
    use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1"

# Writes `k` and `v` of every row group to the cache.
$CLICKHOUSE_CLIENT -q "SELECT sum(k), sum(v) FROM file('${FILE}') SETTINGS ${SETTINGS}"

# Row group 0 is pruned, and PREWHERE does not run in the other row groups. There `k` is not looked up in the cache,
# so the cache has a hit or a miss only for `v`, in three row groups.
$CLICKHOUSE_CLIENT --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_prewhere" -q "
    SELECT sum(v), count() FROM file('${FILE}') PREWHERE k >= 10000 AND k < 40000 SETTINGS ${SETTINGS}"

$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT ProfileEvents['ParquetRowGroupsFullyMatchingPrewhere'], ProfileEvents['ColumnsCacheHits'] + ProfileEvents['ColumnsCacheMisses']
    FROM system.query_log
    WHERE log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_prewhere' AND type = 'QueryFinish' AND current_database = currentDatabase()"

rm -f "${FILE_PATH}"
