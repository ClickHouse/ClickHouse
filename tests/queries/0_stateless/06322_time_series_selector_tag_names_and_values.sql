-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- The argument `return_columns` of `timeSeriesSelector`:
--   'tag_name' returns the column `tag_name` with the names of the tags of the time series, each name once;
--   'tag_value' returns the column `tag_value` with the values of the tag given by the argument `tag_name`, each value once.
-- Both read the tags table only and return no `id`.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_tag_cols;
DROP TABLE IF EXISTS ts_tag_plain;
DROP TABLE IF EXISTS ts_tag_bucketed;

CREATE TABLE ts_tag_cols ENGINE = TimeSeries SETTINGS version = 12, tags_to_columns = {'job': 'job_column', 'instance': 'instance_column'}, recent_samples_ttl_seconds = 0;
CREATE TABLE ts_tag_plain ENGINE = TimeSeries SETTINGS version = 12, recent_samples_ttl_seconds = 0;

INSERT INTO ts_tag_cols (metric_name, tags, samples) VALUES
    ('http_requests', {'job': 'crawler', 'instance': 'host1:8080', 'region': 'eu'}, [(toDateTime64(100, 3), 1.), (toDateTime64(200, 3), 2.)]),
    ('http_requests', {'job': 'crawler', 'instance': 'host2:8080'}, [(toDateTime64(100, 3), 3.), (toDateTime64(4000, 3), 4.)]),
    ('http_requests', {'region': 'us'}, [(toDateTime64(150, 3), 5.)]),
    ('http_errors', {'job': 'api', 'instance': 'host1:8080', 'code': '500'}, [(toDateTime64(4000, 3), 6.)]),
    ('up', {}, [(toDateTime64(100, 3), 1.)]);

INSERT INTO ts_tag_plain (metric_name, tags, samples) VALUES
    ('m', {'b': '2', 'a': '1', 'c': '3'}, [(toDateTime64(100, 3), 1.)]),
    ('m', {'a': '1'}, [(toDateTime64(100, 3), 2.)]),
    ('n', {}, [(toDateTime64(100, 3), 3.)]);

SELECT '-- the returned columns';
DESCRIBE timeSeriesSelector(ts_tag_cols, 'up', return_columns = 'tag_name');
DESCRIBE timeSeriesSelector(ts_tag_cols, 'up', return_columns = 'tag_value', tag_name = 'job');

SELECT '-- tag_name: the names of the tags of the time series';
SELECT tag_name FROM timeSeriesSelector(ts_tag_cols, 'http_requests', return_columns = 'tag_name') ORDER BY tag_name;
SELECT '-';
SELECT tag_name FROM timeSeriesSelector(ts_tag_cols, 'http_errors', return_columns = 'tag_name') ORDER BY tag_name;
SELECT '-';
SELECT tag_name FROM timeSeriesSelector(ts_tag_cols, 'up', return_columns = 'tag_name') ORDER BY tag_name;

SELECT '-- tag_name: each name is returned once';
SELECT count(), uniqExact(tag_name) FROM timeSeriesSelector(ts_tag_cols, '{__name__=~".+"}', return_columns = 'tag_name');

SELECT '-- tag_name: several selectors, no time series';
SELECT tag_name FROM timeSeriesSelector(ts_tag_cols, ['up', 'http_requests{region="us"}'], return_columns = 'tag_name') ORDER BY tag_name;
SELECT count() FROM timeSeriesSelector(ts_tag_cols, 'nothing', return_columns = 'tag_name');

SELECT '-- tag_name: tags stored in the map of tags';
SELECT tag_name FROM timeSeriesSelector(ts_tag_plain, 'm', return_columns = 'tag_name') ORDER BY tag_name;

SELECT '-- tag_value: a tag stored in the map of tags';
SELECT tag_value FROM timeSeriesSelector(ts_tag_cols, 'http_requests', return_columns = 'tag_value', tag_name = 'region') ORDER BY tag_value;

SELECT '-- tag_value: a tag stored in its own column';
SELECT tag_value FROM timeSeriesSelector(ts_tag_cols, '{__name__=~"http_.*"}', return_columns = 'tag_value', tag_name = 'job') ORDER BY tag_value;
SELECT '-';
SELECT tag_value FROM timeSeriesSelector(ts_tag_cols, 'http_requests', return_columns = 'tag_value', tag_name = 'job') ORDER BY tag_value;

SELECT '-- tag_value: the metric name';
SELECT tag_value FROM timeSeriesSelector(ts_tag_cols, '{__name__=~".+"}', return_columns = 'tag_value', tag_name = '__name__') ORDER BY tag_value;
SELECT '-';
SELECT tag_value FROM timeSeriesSelector(ts_tag_cols, '{job="crawler"}', return_columns = 'tag_value', tag_name = '__name__') ORDER BY tag_value;

SELECT '-- tag_value: each value is returned once';
SELECT count(), uniqExact(tag_value) FROM timeSeriesSelector(ts_tag_cols, '{__name__=~".+"}', return_columns = 'tag_value', tag_name = 'job');
SELECT tag_value FROM timeSeriesSelector(ts_tag_plain, 'm', return_columns = 'tag_value', tag_name = 'a');

SELECT '-- tag_value: several selectors';
SELECT tag_value FROM timeSeriesSelector(ts_tag_cols, ['http_errors', 'http_requests{region="eu"}'], return_columns = 'tag_value', tag_name = 'instance') ORDER BY tag_value;
SELECT '-';
SELECT tag_value FROM timeSeriesSelector(ts_tag_cols, ['http_errors', 'http_requests{region="eu"}'], return_columns = 'tag_value', tag_name = 'job') ORDER BY tag_value;

SELECT '-- tag_value: no time series has the tag';
SELECT count() FROM timeSeriesSelector(ts_tag_cols, '{__name__=~".+"}', return_columns = 'tag_value', tag_name = 'nonexistent');

-- The time series are filtered by the time ranges stored for them, as with 'id_tags'.
SELECT '-- the time range';
SELECT tag_name FROM timeSeriesSelector(ts_tag_cols, 'http_requests', min_time = 3000, max_time = 5000, return_columns = 'tag_name') ORDER BY tag_name;
SELECT '-';
SELECT tag_value FROM timeSeriesSelector(ts_tag_cols, '{__name__=~".+"}', min_time = 3000, max_time = 5000, return_columns = 'tag_value', tag_name = '__name__') ORDER BY tag_value;

-- A table of version 14: its tags table stores a row of a time series per time bucket with samples of it.
SELECT '-- a table with bucketed tags';
CREATE TABLE ts_tag_bucketed ENGINE = TimeSeries SETTINGS version = 14, recent_samples_ttl_seconds = 0;
INSERT INTO ts_tag_bucketed (metric_name, tags, samples) VALUES
    ('m', map('host', 'h1'), [(toDateTime64(100, 3), 1.), (toDateTime64(90000, 3), 2.), (toDateTime64(200000, 3), 3.)]),
    ('n', map('host', 'h2'), [(toDateTime64(100, 3), 4.)]);
SELECT tag_name FROM timeSeriesSelector(ts_tag_bucketed, ['m', 'n'], return_columns = 'tag_name') ORDER BY tag_name;
SELECT '-';
SELECT tag_value FROM timeSeriesSelector(ts_tag_bucketed, '{__name__=~".+"}', return_columns = 'tag_value', tag_name = 'host') ORDER BY tag_value;
SELECT '-';
SELECT tag_value FROM timeSeriesSelector(ts_tag_bucketed, '{__name__=~".+"}', min_time = 190000, max_time = 210000, return_columns = 'tag_value', tag_name = 'host') ORDER BY tag_value;

SELECT '-- wrong arguments';
-- 'tag_value' requires a tag name, the other values don't accept it.
SELECT * FROM timeSeriesSelector(ts_tag_cols, 'up', return_columns = 'tag_value'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM timeSeriesSelector(ts_tag_cols, 'up', return_columns = 'tag_value', tag_name = ''); -- { serverError BAD_ARGUMENTS }
SELECT * FROM timeSeriesSelector(ts_tag_cols, 'up', return_columns = 'tag_value', tag_name = 1); -- { serverError BAD_ARGUMENTS }
SELECT * FROM timeSeriesSelector(ts_tag_cols, 'up', return_columns = 'tag_name', tag_name = 'job'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM timeSeriesSelector(ts_tag_cols, 'up', tag_name = 'job'); -- { serverError BAD_ARGUMENTS }
-- No identifiers of time series are returned, so their tags can't be registered for `timeSeriesIdToTags`.
SELECT * FROM timeSeriesSelector(ts_tag_cols, 'up', return_columns = 'tag_name', store_tags_in_context = true); -- { serverError BAD_ARGUMENTS }
SELECT * FROM timeSeriesSelector(ts_tag_cols, 'up', return_columns = 'tag_value', tag_name = 'job', store_tags_in_context = true); -- { serverError BAD_ARGUMENTS }
SELECT id FROM timeSeriesSelector(ts_tag_cols, 'up', return_columns = 'tag_name'); -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE ts_tag_cols;
DROP TABLE ts_tag_plain;
DROP TABLE ts_tag_bucketed;
