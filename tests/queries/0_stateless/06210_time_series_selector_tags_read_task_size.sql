-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- Without a join of the time ranges table, `timeSeriesStoreTags` runs in the streams reading the tags table,
-- so the tags subquery of a selector reads with `merge_tree_min_read_task_size = 1` unless the user set the setting.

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

SELECT count() FROM timeSeriesSelector(ts, 'foo', min_time = 0, max_time = 1000, return_columns = 'timestamp_and_value', store_tags_in_context = true)
SETTINGS log_comment = '06210_latest';

SELECT count() FROM timeSeriesSelector(ts, 'foo', min_time = 0, max_time = 1000, return_columns = 'timestamp_and_value', store_tags_in_context = true)
SETTINGS log_comment = '06210_user_value', merge_tree_min_read_task_size = 8;

SELECT count() FROM timeSeriesSelector(ts12, 'foo', min_time = 0, max_time = 1000, return_columns = 'timestamp_and_value', store_tags_in_context = true)
SETTINGS log_comment = '06210_join';

SELECT count() FROM timeSeriesSelector(ts12_nr, 'foo', min_time = 0, max_time = 1000, return_columns = 'timestamp_and_value', store_tags_in_context = true)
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

DROP TABLE ts;
DROP TABLE ts12;
DROP TABLE ts12_nr;
