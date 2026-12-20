#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

# A `Parquet` file of an object storage whose footer is in the metadata cache and whose columns are all in the columns
# cache is read from the caches alone, without opening the file. The column index (the min/max of the pages) is in the
# file, so such a read can prune row groups by the statistics of the footer, but not pages: a lookup of a few values of a
# sorted column filtered every row of the row group that has them. A file with a row group that the column index can
# prune is read by the ordinary reader, which takes the index from the file and the rows from the columns cache.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ROOT="${CLICKHOUSE_USER_FILES}/${CLICKHOUSE_DATABASE}_cached_page_index"
rm -rf "${ROOT}"
trap 'rm -rf "${ROOT}"' EXIT

# One data file with one row group of 100000 rows, `k` in ascending order, in pages of 1000 rows: the writer closes
# a page after each batch of `output_format_parquet_batch_size` rows once it holds `output_format_parquet_data_page_size`
# bytes. The format settings of an Iceberg write are the ones of the table. Background Iceberg compaction would
# rewrite the file.
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --max_insert_threads=1 --query "
CREATE TABLE t (k Int64, v Int64) ENGINE = IcebergLocal('${ROOT}/t/', 'Parquet')
SETTINGS allow_experimental_iceberg_compaction = 0, output_format_parquet_batch_size = 1000, output_format_parquet_data_page_size = 1,
    output_format_parquet_row_group_size = 100000;
INSERT INTO t SELECT number, number FROM numbers(100000) SETTINGS max_block_size = 100000, max_threads = 1;
" < /dev/null
# A file that was modified just now is not cached.
find "${ROOT}" -name '*.parquet' -exec touch -d "1 minute ago" {} +

# Without PREWHERE: a file that is read with one is never read from the caches alone.
SETTINGS="use_parquet_metadata_cache = 1, input_format_parquet_filter_push_down = 1, input_format_parquet_page_filter_push_down = 1,
    optimize_move_to_prewhere = 0, use_query_condition_cache = 0, enable_parallel_replicas = 0, max_threads = 1"
LOOKUP="SELECT count(), sum(v) FROM t WHERE k BETWEEN 54300 AND 54310"

${CLICKHOUSE_CLIENT} --query "
    ${LOOKUP} SETTINGS ${SETTINGS}, use_columns_cache = 0, log_comment = '${CLICKHOUSE_DATABASE}_without_the_cache';
    -- The first read puts the footer into the metadata cache and the columns into the columns cache.
    SELECT count(), sum(k), sum(v) FROM t SETTINGS ${SETTINGS}, use_columns_cache = 1;
    SELECT count(), sum(k), sum(v) FROM t SETTINGS ${SETTINGS}, use_columns_cache = 1;
    ${LOOKUP} SETTINGS ${SETTINGS}, use_columns_cache = 1, log_comment = '${CLICKHOUSE_DATABASE}_with_the_cache';
    -- No page can be pruned by a condition that every row of the row group passes: such a file is still read from the caches alone.
    SELECT count(), sum(v) FROM t WHERE k < 1000000 SETTINGS ${SETTINGS}, use_columns_cache = 1, log_comment = '${CLICKHOUSE_DATABASE}_all_rows_pass';
    -- The conditions of a JOIN runtime filter could prune pages too, but the rows they leave are filtered by the runtime filter
    -- itself: the file is still read from the caches alone.
    CREATE TABLE dim (k Int64) ENGINE = Memory;
    INSERT INTO dim VALUES (54305), (54306);
    SELECT count(), sum(t.v) FROM t INNER JOIN dim AS d ON t.k = d.k
    SETTINGS ${SETTINGS}, use_columns_cache = 1, enable_join_runtime_filters = 1, join_algorithm = 'hash',
        enable_join_runtime_filters_index_analysis = 1, join_runtime_filter_min_probe_rows = 0, query_plan_join_swap_table = 'false',
        query_plan_optimize_join_order_randomize = 0, use_hash_table_stats_for_join_reordering = 0,
        log_comment = '${CLICKHOUSE_DATABASE}_join';
"

# Both lookups read the rows of one page. If another test has evicted the columns in between, the second lookup reads
# the page from the file, with the same result.
# The read from the caches alone has no task of the reader. The columns cache is shared with the tests that run in
# parallel: if the two columns are not both in it, the file is read by the ordinary reader, which is not checked.
${CLICKHOUSE_CLIENT} --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT replaceOne(log_comment, '${CLICKHOUSE_DATABASE}_', ''), read_rows <= 2000, ProfileEvents['ParquetPrunedPages'] > 0
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday()
        AND log_comment IN ('${CLICKHOUSE_DATABASE}_without_the_cache', '${CLICKHOUSE_DATABASE}_with_the_cache')
    ORDER BY event_time_microseconds;
    SELECT replaceOne(log_comment, '${CLICKHOUSE_DATABASE}_', ''), read_rows,
        ProfileEvents['ColumnsCacheHits'] < 2 OR ProfileEvents['ParquetDecodingTasks'] = 0
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday()
        AND log_comment = '${CLICKHOUSE_DATABASE}_all_rows_pass';
    SELECT replaceOne(log_comment, '${CLICKHOUSE_DATABASE}_', ''),
        ProfileEvents['ColumnsCacheHits'] < 2 OR ProfileEvents['ParquetDecodingTasks'] = 0
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday()
        AND log_comment = '${CLICKHOUSE_DATABASE}_join'"
