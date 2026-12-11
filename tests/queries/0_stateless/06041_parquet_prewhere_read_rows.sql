-- Rows that `PREWHERE` filters out in the Parquet reader count as read, as they do for `MergeTree` and `Memory`
-- (see `05138_memory_prewhere_read_rows`): `read_rows`, `SelectedRows` and the progress bar count the rows that
-- the source scanned, not the rows it returned. The reader returns no chunk at all for a row subgroup in which
-- no row passes, so the rows of such a subgroup have to be reported without a chunk.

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

SYSTEM FLUSH LOGS query_log;

-- All six read all the 100000 rows of the file.
SELECT log_comment, read_rows
FROM system.query_log
WHERE event_date >= yesterday()
    AND current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND log_comment IN ('06041_prewhere_some_rows', '06041_prewhere_no_row', '06041_prewhere_missing_column',
        '06041_prewhere_aggregate_function_states', '06041_where_moved_to_prewhere', '06041_where_without_prewhere')
ORDER BY log_comment;
