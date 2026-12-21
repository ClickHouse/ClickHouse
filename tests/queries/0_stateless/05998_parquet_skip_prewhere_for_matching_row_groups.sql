-- The same conditions repeat below. Without this setting, the query condition cache can skip row groups
-- before their statistics are checked.
SET use_query_condition_cache = 0;
SET input_format_parquet_filter_push_down = 1, input_format_parquet_skip_prewhere_for_matching_row_groups = 1;

-- Four row groups of 10000 rows. `k` is the row number, so row group i holds `k` from 10000 * i to 10000 * i + 9999.
-- `n` is `k` with NULL in every thousandth row. `s` has the three values from `g<i>0` to `g<i>2` in row group i.
INSERT INTO FUNCTION file(currentDatabase() || '_skip_prewhere.parquet')
SELECT number AS k, intHash32(number) % 1000 AS v, if(number % 1000 = 0, NULL, number) AS n,
    'g' || toString(intDiv(number, 10000)) || toString(number % 3) AS s, number / 10 AS f
FROM numbers(40000)
SETTINGS output_format_parquet_row_group_size = 10000, output_format_parquet_row_group_size_bytes = 536870912,
    max_block_size = 10000, max_threads = 1, engine_file_truncate_on_insert = 1;

-- Row group 0 is pruned, row group 1 is cut by the window, row groups 2 and 3 lie inside it.
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet') PREWHERE k >= 15000 AND k < 40000
SETTINGS log_comment = 'window';
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet') PREWHERE k >= 15000 AND k < 40000
SETTINGS input_format_parquet_skip_prewhere_for_matching_row_groups = 0, log_comment = 'window, off';

-- The statistics of `v` cannot show that `v < 500` holds for every row, but they show it for `v < 1000`.
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet') PREWHERE k >= 15000 AND k < 40000 AND v < 500
SETTINGS log_comment = 'v < 500';
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet') PREWHERE k >= 15000 AND k < 40000 AND v < 1000
SETTINGS log_comment = 'v < 1000';

-- Every row group of `n` has NULL, which passes no comparison.
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet') PREWHERE n >= 15000 AND n < 40000
SETTINGS log_comment = 'nullable';

-- When NULL is read as 0, the range of the statistics holds 0 too. So `n < 40000` passes every row, and `n >= 1` does not.
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet', Parquet, 'k UInt64, v UInt16, n UInt64') PREWHERE n < 40000
SETTINGS input_format_null_as_default = 1, log_comment = 'null as default';
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet', Parquet, 'k UInt64, v UInt16, n UInt64') PREWHERE n >= 1
SETTINGS input_format_null_as_default = 1, log_comment = 'null as default, NULL fails';

-- `s` is both in the result and the only input of PREWHERE, so its dictionary pages are read as references to the
-- dictionary values. Where PREWHERE does not run, the reader expands them as well.
SELECT s, count() FROM file(currentDatabase() || '_skip_prewhere.parquet') PREWHERE s >= 'g11' GROUP BY s ORDER BY s
SETTINGS log_comment = 'dictionary';

-- The reader returns only the number of rows, so every column is read only for PREWHERE.
SELECT count() FROM file(currentDatabase() || '_skip_prewhere.parquet') PREWHERE k >= 15000 AND k < 40000
SETTINGS log_comment = 'count';

-- The TopN filter on `f` runs before PREWHERE, also in the row groups where PREWHERE does not run.
SELECT f FROM file(currentDatabase() || '_skip_prewhere.parquet') PREWHERE k >= 15000 AND k < 40000 ORDER BY f DESC LIMIT 3
SETTINGS use_top_k_dynamic_filtering = 1, log_comment = 'top k';

-- A WHERE that moves to PREWHERE.
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet') WHERE k >= 15000 AND k < 40000
SETTINGS optimize_move_to_prewhere = 1, log_comment = 'where';

-- A prefix pattern is the exact range of the strings with the prefix, so it passes every row of row group 2.
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet') PREWHERE s LIKE 'g2%'
SETTINGS log_comment = 'like prefix';

-- The statistics cannot show that every row passes. A float column can have NaN, which min/max do not include.
-- A pattern with more than a prefix gives a wider range than the pattern. A column that is not in the file has no statistics.
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet') PREWHERE f >= 0
SETTINGS log_comment = 'float';
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet') PREWHERE s LIKE 'g2%1'
SETTINGS log_comment = 'like pattern';
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet', Parquet, 'k UInt64, v UInt16, m UInt32') PREWHERE m = 0
SETTINGS log_comment = 'missing column';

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
    AND log_comment IN ('window', 'window, off', 'v < 500', 'v < 1000', 'nullable', 'null as default', 'null as default, NULL fails',
        'dictionary', 'count', 'top k', 'where', 'like prefix', 'float', 'like pattern', 'missing column', 'table', 'table with a row policy')
ORDER BY event_time_microseconds;

-- Both conditions read `CAST(k, 'UInt32')`, which can throw, so they are two steps and the first passes it to the second.
-- With page filtering off, the steps filter only row group 1: all its rows, then the ones that pass the first step.
SELECT sum(v), count() FROM file(currentDatabase() || '_skip_prewhere.parquet')
PREWHERE CAST(k, 'UInt32') >= 15000 AND CAST(k, 'UInt32') < 40000
SETTINGS input_format_parquet_page_filter_push_down = 0, log_comment = 'shared subexpression';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['ParquetRowGroupsFullyMatchingPrewhere'], ProfileEvents['ParquetRowsFilterExpression']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'shared subexpression';
