-- Tags: no-fasttest, no-parallel-replicas
-- Tag no-fasttest: depends on MinIO via s3_conn.
-- Tag no-parallel-replicas: read_rows is reported per replica; the assertion checks the local query_log.

-- The `url` and `s3` versions of `06041_parquet_prewhere_read_rows`: rows that `PREWHERE` filters out in the Parquet
-- reader count as read. `url`, and `s3` with the other object storages, report the rows read from sources of their own.

-- A cached verdict of the condition would let the later queries skip row groups, and read fewer rows.
SET use_query_condition_cache = 0;

-- 100000 rows, in 9 row groups of about 11000 rows.
INSERT INTO FUNCTION s3(s3_conn,
    filename = '06042_parquet_prewhere_read_rows_url_s3/' || currentDatabase() || '.parquet',
    format = Parquet,
    structure = 'number UInt64, s String')
SELECT number, toString(number) FROM numbers(100000)
SETTINGS output_format_parquet_row_group_size = 10000, s3_truncate_on_insert = 1;

-- One row passes in row group 0, and one in row group 4. In the other row groups, the last four included,
-- no row passes.
SELECT count() FROM s3(s3_conn, filename = '06042_parquet_prewhere_read_rows_url_s3/' || currentDatabase() || '.parquet',
    format = Parquet)
PREWHERE number % 50000 = 7
SETTINGS enable_filesystem_cache = 0, log_comment = '06042_s3_prewhere_some_rows';

-- No row passes, so the reader returns no chunk at all.
SELECT count() FROM s3(s3_conn, filename = '06042_parquet_prewhere_read_rows_url_s3/' || currentDatabase() || '.parquet',
    format = Parquet)
PREWHERE number % 2 = 2
SETTINGS enable_filesystem_cache = 0, log_comment = '06042_s3_prewhere_no_row';

SELECT count() FROM url('http://localhost:11111/test/06042_parquet_prewhere_read_rows_url_s3/' || currentDatabase() || '.parquet',
    Parquet)
PREWHERE number % 50000 = 7
SETTINGS enable_filesystem_cache = 0, log_comment = '06042_url_prewhere_some_rows';

SELECT count() FROM url('http://localhost:11111/test/06042_parquet_prewhere_read_rows_url_s3/' || currentDatabase() || '.parquet',
    Parquet)
PREWHERE number % 2 = 2
SETTINGS enable_filesystem_cache = 0, log_comment = '06042_url_prewhere_no_row';

SYSTEM FLUSH LOGS query_log;

-- All four read all the 100000 rows of the file.
SELECT log_comment, read_rows
FROM system.query_log
WHERE event_date >= yesterday()
    AND current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND log_comment IN ('06042_s3_prewhere_some_rows', '06042_s3_prewhere_no_row', '06042_url_prewhere_some_rows',
        '06042_url_prewhere_no_row')
ORDER BY log_comment;
