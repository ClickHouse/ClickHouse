-- The same conditions repeat below. Without this setting, the query condition cache can skip row groups
-- before their statistics are checked.
SET use_query_condition_cache = 0;

-- Four row groups of 10000 rows. `k` is the row number, so row group i holds `k` from 10000 * i to 10000 * i + 9999.
-- `n` is `k` with NULL in every thousandth row.
INSERT INTO FUNCTION file(currentDatabase() || '_skip_prewhere.parquet')
SELECT number AS k, intHash32(number) % 1000 AS v, if(number % 1000 = 0, NULL, number) AS n
FROM numbers(40000)
SETTINGS output_format_parquet_row_group_size = 10000, output_format_parquet_row_group_size_bytes = 536870912,
    max_block_size = 10000, max_threads = 1, engine_file_truncate_on_insert = 1;

-- Row group 0 is pruned, row group 1 is cut by the window, row groups 2 and 3 lie inside it.
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet') PREWHERE k >= 15000 AND k < 40000
SETTINGS input_format_parquet_filter_push_down = 1, input_format_parquet_skip_prewhere_for_matching_row_groups = 1, log_comment = 'window';
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet') PREWHERE k >= 15000 AND k < 40000
SETTINGS input_format_parquet_filter_push_down = 1, input_format_parquet_skip_prewhere_for_matching_row_groups = 0, log_comment = 'window, off';

-- The statistics of `v` cannot show that `v < 500` holds for every row, but they show it for `v < 1000`.
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet') PREWHERE k >= 15000 AND k < 40000 AND v < 500
SETTINGS input_format_parquet_filter_push_down = 1, input_format_parquet_skip_prewhere_for_matching_row_groups = 1, log_comment = 'v < 500';
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet') PREWHERE k >= 15000 AND k < 40000 AND v < 1000
SETTINGS input_format_parquet_filter_push_down = 1, input_format_parquet_skip_prewhere_for_matching_row_groups = 1, log_comment = 'v < 1000';

-- Every row group of `n` has NULL, which passes no comparison.
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet') PREWHERE n >= 15000 AND n < 40000
SETTINGS input_format_parquet_filter_push_down = 1, input_format_parquet_skip_prewhere_for_matching_row_groups = 1, log_comment = 'nullable';

-- A row policy is not skipped on the statistics, even when they show that it holds for every row.
-- A File table takes its format settings from the CREATE query.
CREATE TABLE t_policy (k UInt64, v UInt16) ENGINE = File(Parquet)
SETTINGS input_format_parquet_filter_push_down = 1, input_format_parquet_skip_prewhere_for_matching_row_groups = 1,
    output_format_parquet_row_group_size = 10000, output_format_parquet_row_group_size_bytes = 536870912;
INSERT INTO t_policy SELECT number, intHash32(number) % 1000 FROM numbers(40000) SETTINGS max_block_size = 10000, max_threads = 1;
SELECT sum(v), count() FROM t_policy PREWHERE k >= 15000 AND k < 40000 SETTINGS log_comment = 'table';
CREATE ROW POLICY policy_05998 ON t_policy USING k < 1000000 TO ALL;
SELECT sum(v), count() FROM t_policy PREWHERE k >= 15000 AND k < 40000 SETTINGS log_comment = 'table with a row policy';
DROP ROW POLICY policy_05998 ON t_policy;
DROP TABLE t_policy;

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['ParquetRowGroupsFullyMatchingPrewhere']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('window', 'window, off', 'v < 500', 'v < 1000', 'nullable', 'table', 'table with a row policy')
ORDER BY event_time_microseconds;
