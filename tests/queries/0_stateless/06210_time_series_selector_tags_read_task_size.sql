-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- Without a join of the time ranges table, `timeSeriesStoreTags` runs in the streams reading the tags table,
-- so the tags subquery of a selector reads with its own `merge_tree_min_read_task_size` unless the user set the setting.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
DROP TABLE IF EXISTS ts12;
DROP TABLE IF EXISTS ts12_nr;

CREATE TABLE ts ENGINE = TimeSeries;
CREATE TABLE ts12 ENGINE = TimeSeries SETTINGS version = 12;
CREATE TABLE ts12_nr ENGINE = TimeSeries SETTINGS version = 12, store_time_ranges = 0;

INSERT INTO ts (metric_name, tags, samples) VALUES ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1)]);
INSERT INTO ts12 (metric_name, tags, samples) VALUES ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1)]);
INSERT INTO ts12_nr (metric_name, tags, samples) VALUES ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1)]);

SELECT count() FROM timeSeriesSelector(ts, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value', store_tags_in_context = true)
SETTINGS log_comment = '06210_latest';

SELECT count() FROM timeSeriesSelector(ts, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value', store_tags_in_context = true)
SETTINGS log_comment = '06210_user_value', merge_tree_min_read_task_size = 8;

SELECT count() FROM timeSeriesSelector(ts12, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value', store_tags_in_context = true)
SETTINGS log_comment = '06210_join';

SELECT count() FROM timeSeriesSelector(ts12_nr, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value', store_tags_in_context = true)
SETTINGS log_comment = '06210_no_join';

SYSTEM FLUSH LOGS query_log, text_log;
SELECT q.log_comment, countSubstrings(t.message, 'merge_tree_min_read_task_size') AS clauses
FROM system.text_log AS t
INNER JOIN
(
    SELECT query_id, log_comment FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, '06210_')
) AS q USING (query_id)
WHERE t.event_date >= yesterday() AND t.logger_name = 'StorageTimeSeriesSelector' AND startsWith(t.message, 'Will execute query:')
ORDER BY q.log_comment
SETTINGS max_rows_to_read = 0; -- system.text_log can be really big

-- A task reads at least 8192 rows of the tags table: `merge_tree_min_read_task_size` is 8192 divided by the granularity of the
-- tags table, rounded up, and 1 for a granularity of at least 8192.
DROP TABLE IF EXISTS ts_g8192;
DROP TABLE IF EXISTS ts_g1024;
DROP TABLE IF EXISTS ts_g3000;
DROP TABLE IF EXISTS ts_g16384;

CREATE TABLE ts_g8192 ENGINE = TimeSeries SETTINGS tags_index_granularity = 8192;
CREATE TABLE ts_g1024 ENGINE = TimeSeries SETTINGS tags_index_granularity = 1024;
CREATE TABLE ts_g3000 ENGINE = TimeSeries SETTINGS tags_index_granularity = 3000;
CREATE TABLE ts_g16384 ENGINE = TimeSeries SETTINGS tags_index_granularity = 16384;

INSERT INTO ts_g8192 (metric_name, tags, samples) VALUES ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1)]);
INSERT INTO ts_g1024 (metric_name, tags, samples) VALUES ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1)]);
INSERT INTO ts_g3000 (metric_name, tags, samples) VALUES ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1)]);
INSERT INTO ts_g16384 (metric_name, tags, samples) VALUES ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1)]);

SELECT count() FROM timeSeriesSelector(ts_g8192, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value', store_tags_in_context = true)
SETTINGS log_comment = '06210g_8192';

SELECT count() FROM timeSeriesSelector(ts_g1024, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value', store_tags_in_context = true)
SETTINGS log_comment = '06210g_1024';

SELECT count() FROM timeSeriesSelector(ts_g3000, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value', store_tags_in_context = true)
SETTINGS log_comment = '06210g_3000';

SELECT count() FROM timeSeriesSelector(ts_g16384, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value', store_tags_in_context = true)
SETTINGS log_comment = '06210g_16384';

SYSTEM FLUSH LOGS query_log, text_log;
SELECT q.log_comment, extract(t.message, 'merge_tree_min_read_task_size = (\\d+)') AS min_read_task_size
FROM system.text_log AS t
INNER JOIN
(
    SELECT query_id, log_comment FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
        AND (startsWith(log_comment, '06210g_') OR log_comment = '06210_latest')
) AS q USING (query_id)
WHERE t.event_date >= yesterday() AND t.logger_name = 'StorageTimeSeriesSelector' AND startsWith(t.message, 'Will execute query:')
ORDER BY q.log_comment
SETTINGS max_rows_to_read = 0; -- system.text_log can be really big

-- On remote disks without a filesystem cache, the tags read also asks for tasks of at least 4 MiB, unless the user set that size.
-- The test runner can set the alias `filesystem_prefetch_min_bytes_for_single_read_task`, so it's reset first.
SET filesystem_prefetch_min_bytes_for_single_read_task = DEFAULT;

DROP TABLE IF EXISTS ts_s3;
DROP TABLE IF EXISTS ts_s3_cache;
DROP TABLE IF EXISTS ts_local_s3;

-- A wide part, because the pool takes the size of a compact part, with its text index, as the size of the columns to read.
CREATE TABLE ts_s3 ENGINE = TimeSeries TAGS INNER SETTINGS storage_policy = 's3_no_cache', min_bytes_for_wide_part = 0;
CREATE TABLE ts_s3_cache ENGINE = TimeSeries TAGS INNER SETTINGS storage_policy = 's3_cache';
CREATE TABLE ts_local_s3 ENGINE = TimeSeries TAGS INNER SETTINGS storage_policy = 'local_remote';

INSERT INTO ts_s3 (metric_name, tags, samples) SELECT 'foo', map('v', randomPrintableASCII(200)), [(toDateTime64(100, 3), 1)] FROM numbers(40000);
INSERT INTO ts_s3_cache (metric_name, tags, samples) VALUES ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1)]);
INSERT INTO ts_local_s3 (metric_name, tags, samples) VALUES ('foo', map('env', 'prod'), [(toDateTime64(100, 3), 1)]);

-- The prefetched pool logs the size of its tasks. It depends on the columns in PREWHERE, so the matcher has to read the `tags`.
-- `06210r_s3_user` sets 2 MiB, which is also the default.
SET max_threads = 1, remote_filesystem_read_method = 'threadpool', allow_prefetched_read_pool_for_remote_filesystem = 1,
    filesystem_prefetch_step_marks = 0, filesystem_prefetch_step_bytes = 0;

SELECT count() FROM timeSeriesSelector(ts_s3, 'foo{v!=""}', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value', store_tags_in_context = true)
SETTINGS log_comment = '06210r_s3';

SELECT count() FROM timeSeriesSelector(ts_s3, 'foo{v!=""}', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value', store_tags_in_context = true)
SETTINGS log_comment = '06210r_s3_user', filesystem_prefetch_min_bytes_for_single_read_task = 2097152;

SELECT count() FROM timeSeriesSelector(ts_s3_cache, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value', store_tags_in_context = true)
SETTINGS log_comment = '06210r_s3_cache';

SELECT count() FROM timeSeriesSelector(ts_local_s3, 'foo', min_time = 0, max_time = 1000, return_columns = 'id_timestamp_value', store_tags_in_context = true)
SETTINGS log_comment = '06210r_local_s3';

SYSTEM FLUSH LOGS query_log, text_log;
SELECT q.log_comment, extract(t.message, 'merge_tree_min_read_task_size = (\\d+)') AS min_read_task_size,
    extract(t.message, 'merge_tree_min_bytes_per_task_for_remote_reading = (\\d+)') AS min_bytes_per_task
FROM system.text_log AS t
INNER JOIN
(
    SELECT query_id, log_comment FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, '06210r_')
) AS q USING (query_id)
WHERE t.event_date >= yesterday() AND t.logger_name = 'StorageTimeSeriesSelector' AND startsWith(t.message, 'Will execute query:')
ORDER BY q.log_comment
SETTINGS max_rows_to_read = 0; -- system.text_log can be really big

-- The pool really cuts bigger tasks: the step of the read is longer than with 2 MiB.
SELECT maxIf(t.step, q.log_comment = '06210r_s3_user') > 0
    AND maxIf(t.step, q.log_comment = '06210r_s3') > maxIf(t.step, q.log_comment = '06210r_s3_user')
FROM
(
    SELECT query_id, toUInt64OrZero(extract(message, 'prefetch_step_marks: (\\d+)')) AS step FROM system.text_log
    WHERE event_date >= yesterday() AND logger_name LIKE '%.inner_id.tags.%' AND message LIKE '%prefetch_step_marks: %'
) AS t
INNER JOIN
(
    SELECT query_id, log_comment FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, '06210r_')
) AS q USING (query_id)
SETTINGS max_rows_to_read = 0; -- system.text_log can be really big

DROP TABLE ts;
DROP TABLE ts12;
DROP TABLE ts12_nr;
DROP TABLE ts_g8192;
DROP TABLE ts_g1024;
DROP TABLE ts_g3000;
DROP TABLE ts_g16384;
DROP TABLE ts_s3;
DROP TABLE ts_s3_cache;
DROP TABLE ts_local_s3;
