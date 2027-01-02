#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `null_count` of the row group statistics is optional, and writers of the old format leave it out while
# writing `min_value` and `max_value`. Then a row group may hold NULLs: `IS NULL` must not skip it, and a
# range condition must not skip PREWHERE in it, but the range condition can still skip row groups by min/max.
#
# Both files hold the same 10 rows (id UInt32, x Nullable(Int64)) in two row groups of 5 rows:
# x in {1, 2, NULL, 4, 5} and x in {100, ..., 104}. The checked-in file is the one written below with
# `null_count` removed from the footer, so it has the same min/max and no `null_count`.
WITHOUT="${CLICKHOUSE_DATABASE}_06155_without_null_count.parquet"
WITH="${CLICKHOUSE_DATABASE}_06155_with_null_count.parquet"
cp "$CUR_DIR/data_parquet/06155_statistics_without_null_count.parquet" "$CLICKHOUSE_USER_FILES/$WITHOUT"

$CLICKHOUSE_CLIENT --query "
INSERT INTO FUNCTION file('$WITH', Parquet)
SELECT number::UInt32 AS id, if(number = 2, NULL, if(number < 5, number + 1, number + 95))::Nullable(Int64) AS x
FROM numbers(10)
SETTINGS engine_file_truncate_on_insert = 1, output_format_parquet_row_group_size = 5,
    output_format_parquet_row_group_size_bytes = 536870912, output_format_parquet_write_page_index = 0,
    output_format_parquet_write_bloom_filter = 0;

SELECT 'statistics';
SELECT 'without', c.statistics.min, c.statistics.max, c.statistics.null_count
FROM file('$WITHOUT', ParquetMetadata) ARRAY JOIN row_groups AS rg ARRAY JOIN rg.columns AS c WHERE c.name = 'x';
SELECT 'with', c.statistics.min, c.statistics.max, c.statistics.null_count
FROM file('$WITH', ParquetMetadata) ARRAY JOIN row_groups AS rg ARRAY JOIN rg.columns AS c WHERE c.name = 'x';

-- Only the row group statistics prune: no page index, bloom filter or dictionary filter.
SET input_format_parquet_filter_push_down = 1, input_format_parquet_page_filter_push_down = 0,
    input_format_parquet_bloom_filter_push_down = 0, input_format_parquet_dictionary_filter_push_down = 0,
    input_format_parquet_skip_prewhere_for_matching_row_groups = 1, optimize_move_to_prewhere = 1,
    use_query_condition_cache = 0, use_parquet_metadata_cache = 0;

SELECT 'results';
-- Without null_count both row groups may hold NULLs, so IS NULL skips none; with it, it skips the second.
SELECT count(), sum(id) FROM file('$WITHOUT', Parquet) WHERE x IS NULL SETTINGS log_comment = 'q06155_without_is_null';
SELECT count(), sum(id) FROM file('$WITH', Parquet) WHERE x IS NULL SETTINGS log_comment = 'q06155_with_is_null';
-- min/max still skip the first row group.
SELECT count(), sum(id) FROM file('$WITHOUT', Parquet) WHERE x > 50 SETTINGS log_comment = 'q06155_without_gt_50';
SELECT count(), sum(id) FROM file('$WITH', Parquet) WHERE x > 50 SETTINGS log_comment = 'q06155_with_gt_50';
-- The range of a row group that may hold NULLs includes NULL as negative infinity, so an upper bound does not
-- skip the second row group without null_count; with it, the second row group has no NULL and is skipped.
SELECT count(), sum(id) FROM file('$WITHOUT', Parquet) WHERE x < 50 SETTINGS log_comment = 'q06155_without_lt_50';
SELECT count(), sum(id) FROM file('$WITH', Parquet) WHERE x < 50 SETTINGS log_comment = 'q06155_with_lt_50';
-- min/max show that all values match, but PREWHERE is skipped only in a row group known to have no NULL:
-- none without null_count, the second one with it. The NULL row is excluded either way.
SELECT count(), sum(id) FROM file('$WITHOUT', Parquet) PREWHERE x >= 1 SETTINGS log_comment = 'q06155_without_prewhere_ge_1';
SELECT count(), sum(id) FROM file('$WITH', Parquet) PREWHERE x >= 1 SETTINGS log_comment = 'q06155_with_prewhere_ge_1';

SYSTEM FLUSH LOGS query_log;
SELECT 'profile events';
SELECT replaceOne(log_comment, 'q06155_', ''), ProfileEvents['ParquetPrunedRowGroups'], ProfileEvents['ParquetReadRowGroups'],
    ProfileEvents['ParquetRowsFilterExpression']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'q06155\\\\_%'
ORDER BY log_comment;
"

rm -f "$CLICKHOUSE_USER_FILES/$WITHOUT" "$CLICKHOUSE_USER_FILES/$WITH"
