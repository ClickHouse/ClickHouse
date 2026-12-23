-- Rows that the filter steps of the Parquet reader drop (`PREWHERE`, a row policy, the TopN filter of `ORDER BY ... LIMIT`)
-- count as read, as they do for `MergeTree` and `Memory` (see `05138_memory_prewhere_read_rows`): `read_rows`,
-- `SelectedRows` and the progress bar count the rows that the source scanned, not the rows it returned. The reader
-- returns no chunk at all for a row subgroup in which no row passes, so the rows of such a subgroup have to be
-- reported without a chunk, with the bytes of only the columns that the filter steps read.

SET engine_file_truncate_on_insert = 1;
-- A cached verdict of the condition would let the later queries skip row groups, and read fewer rows.
SET use_query_condition_cache = 0;

-- 100000 rows, in 9 row groups of about 11000 rows.
INSERT INTO FUNCTION file(currentDatabase() || '_06041.parquet', Parquet, 'number UInt64, s String')
SELECT number, toString(number) FROM numbers(100000)
SETTINGS output_format_parquet_row_group_size = 10000;

-- One row passes in row group 0, and one in row group 4. In the other row groups, the last four included,
-- no row passes.
SELECT count() FROM file(currentDatabase() || '_06041.parquet', Parquet)
PREWHERE number % 50000 = 7
SETTINGS log_comment = '06041_prewhere_some_rows';

-- No row passes, so the reader returns no chunk at all.
SELECT count() FROM file(currentDatabase() || '_06041.parquet', Parquet)
PREWHERE number % 2 = 2
SETTINGS log_comment = '06041_prewhere_no_row';

-- The filter is on a column that the file doesn't have, so the reader reads no bytes, and no row passes.
-- The rows still count as read, though they come with no bytes.
SELECT count() FROM file(currentDatabase() || '_06041.parquet', Parquet, 'missing UInt64')
PREWHERE missing = 1
SETTINGS input_format_parquet_allow_missing_columns = 1, log_comment = '06041_prewhere_missing_column';

-- With `aggregate_function_input_format = 'value'`, another input format wraps the Parquet reader, and passes on the
-- rows it read.
SELECT length(maxMerge(s))
FROM file(currentDatabase() || '_06041.parquet', Parquet, 'number UInt64, s AggregateFunction(max, String)')
PREWHERE number % 50000 = 7
SETTINGS aggregate_function_input_format = 'value', log_comment = '06041_prewhere_aggregate_function_states';

-- The same filter, moved to `PREWHERE` by the optimizer, as it is in most queries.
SELECT sum(length(s)) FROM file(currentDatabase() || '_06041.parquet', Parquet)
WHERE number % 50000 = 7
SETTINGS optimize_move_to_prewhere = 1, log_comment = '06041_where_moved_to_prewhere';

-- Without `PREWHERE`, for comparison: the filter runs after the reader, which returns every row.
SELECT count() FROM file(currentDatabase() || '_06041.parquet', Parquet)
WHERE number % 50000 = 7
SETTINGS optimize_move_to_prewhere = 0, log_comment = '06041_where_without_prewhere';

-- No row passes, so `s` is never read: only the bytes of `number` count, fewer than without `PREWHERE`, which
-- reads both columns.
SELECT sum(length(s)) FROM file(currentDatabase() || '_06041.parquet', Parquet)
PREWHERE number % 2 = 2
SETTINGS use_columns_cache = 0, log_comment = '06041_prewhere_bytes';

SELECT sum(length(s)) FROM file(currentDatabase() || '_06041.parquet', Parquet)
WHERE number % 2 = 2
SETTINGS optimize_move_to_prewhere = 0, use_columns_cache = 0, log_comment = '06041_where_bytes';

-- The TopN filter of `ORDER BY ... LIMIT` drops rows too, after reading their sort key, and they count as read.
-- `k` is a float, which can be `nan`, so neither row group statistics nor page bounds can skip its rows: every row is read.
INSERT INTO FUNCTION file(currentDatabase() || '_06041_top_k.parquet', Parquet, 'k Float64')
SELECT number % 1000 FROM numbers(100000)
SETTINGS output_format_parquet_row_group_size = 10000;

SELECT k FROM file(currentDatabase() || '_06041_top_k.parquet', Parquet)
ORDER BY k LIMIT 3
SETTINGS use_top_k_dynamic_filtering = 1, query_plan_max_limit_for_top_k_optimization = 10000, max_threads = 1,
    log_comment = '06041_top_k_filter';

-- A row policy is not `PREWHERE`: the reader runs it as the row-level filter step. The rows it drops count as read too.
DROP TABLE IF EXISTS t_06041;
CREATE TABLE t_06041 (number UInt64, s String) ENGINE = File(Parquet);
INSERT INTO t_06041 SELECT number, toString(number) FROM numbers(100000)
SETTINGS output_format_parquet_row_group_size = 10000;
CREATE ROW POLICY OR REPLACE p_06041 ON t_06041 USING number % 50000 = 7 TO ALL;

SELECT count() FROM t_06041 SETTINGS log_comment = '06041_row_policy';

DROP ROW POLICY p_06041 ON t_06041;
DROP TABLE t_06041;

SYSTEM FLUSH LOGS query_log;

-- All of them read all the 100000 rows of the file.
SELECT log_comment, read_rows
FROM system.query_log
WHERE event_date >= yesterday()
    AND current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND log_comment IN ('06041_prewhere_some_rows', '06041_prewhere_no_row', '06041_prewhere_missing_column',
        '06041_prewhere_aggregate_function_states', '06041_where_moved_to_prewhere', '06041_where_without_prewhere',
        '06041_prewhere_bytes', '06041_where_bytes', '06041_top_k_filter', '06041_row_policy')
ORDER BY log_comment;

SELECT bytes_with_prewhere > 0, bytes_with_prewhere < bytes_without_prewhere
FROM
(
    SELECT
        sumIf(read_bytes, log_comment = '06041_prewhere_bytes') AS bytes_with_prewhere,
        sumIf(read_bytes, log_comment = '06041_where_bytes') AS bytes_without_prewhere
    FROM system.query_log
    WHERE event_date >= yesterday()
        AND current_database = currentDatabase()
        AND type = 'QueryFinish'
        AND log_comment IN ('06041_prewhere_bytes', '06041_where_bytes')
);
