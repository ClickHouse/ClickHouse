-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- The argument `selector` of `timeSeriesSelector` can be an array of instant selectors:
-- the function reads the time series matching at least one of them, each time series once.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_multi;
DROP TABLE IF EXISTS ts_multi_bucketed;

CREATE TABLE ts_multi ENGINE = TimeSeries SETTINGS version = 12, tags_to_columns = {'job': 'job_column'}, recent_samples_ttl_seconds = 0;

INSERT INTO ts_multi (metric_name, tags, samples) VALUES
    ('http_requests', {'job': 'crawler', 'region': 'eu'}, [(toDateTime64(100, 3), 1.), (toDateTime64(200, 3), 2.)]),
    ('http_requests', {'job': 'api'}, [(toDateTime64(100, 3), 3.)]),
    ('http_errors', {'job': 'api', 'code': '500'}, [(toDateTime64(150, 3), 4.)]),
    ('up', {}, [(toDateTime64(100, 3), 5.), (toDateTime64(4000, 3), 6.)]);

SELECT '-- the time series matching at least one of the selectors';
SELECT tags FROM timeSeriesSelector(ts_multi, ['http_errors', 'up']) ORDER BY tags;

SELECT '-- a time series matching several selectors is returned once';
SELECT tags FROM timeSeriesSelector(ts_multi, ['http_requests', '{job="api"}', 'http_requests{region="eu"}']) ORDER BY tags;
SELECT count(), uniqExact(id) FROM timeSeriesSelector(ts_multi, ['http_requests', '{job="api"}', 'http_requests{region="eu"}']);

SELECT '-- and its samples are returned once';
SELECT count(), sum(value)
FROM timeSeriesSelector(ts_multi, ['http_requests', '{job="api"}'], min_time = 0, max_time = 5000, return_columns = 'id_timestamp_value');
SELECT uniqExact(id), sum(arraySum(x -> x.2, samples))
FROM timeSeriesSelector(ts_multi, ['http_requests', '{job="api"}'], min_time = 0, max_time = 5000, return_columns = 'id_samples');

SELECT '-- the tags registered for timeSeriesIdToTags';
SELECT count(), countIf(t.tags = p.tags)
FROM timeSeriesSelector(ts_multi, ['up', 'http_errors']) AS t
INNER JOIN
(
    SELECT id, timeSeriesIdToTags(id) AS tags
    FROM timeSeriesSelector(ts_multi, ['up', 'http_errors'], min_time = 0, max_time = 5000, return_columns = 'id_samples', store_tags_in_context = true)
    GROUP BY id
) AS p ON t.id = p.id;

SELECT '-- the time range';
SELECT value FROM timeSeriesSelector(ts_multi, ['up', 'http_requests'], min_time = 3000, max_time = 5000, return_columns = 'id_timestamp_value');
SELECT tags FROM timeSeriesSelector(ts_multi, ['up', 'http_requests'], min_time = 3000, max_time = 5000) ORDER BY tags;

SELECT '-- an array of one selector, an empty array';
SELECT count() FROM timeSeriesSelector(ts_multi, ['http_requests']);
SELECT count() FROM timeSeriesSelector(ts_multi, []);
SELECT count() FROM timeSeriesSelector(ts_multi, [], min_time = 0, max_time = 5000, return_columns = 'id_samples');

SELECT '-- the selectors given by name, and as a constant expression';
SELECT count() FROM timeSeriesSelector(table = 'ts_multi', selector = ['up', 'http_errors']);
SELECT count() FROM timeSeriesSelector(ts_multi, ['http_' || 'requests', 'up']);

SELECT '-- wrong selectors';
-- Not an instant selector, not a selector at all.
SELECT * FROM timeSeriesSelector(ts_multi, ['up', 'up[5m]']); -- { serverError BAD_ARGUMENTS }
SELECT * FROM timeSeriesSelector(ts_multi, ['up', 'not valid!!!']); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
-- Neither a string nor an array of strings.
SELECT * FROM timeSeriesSelector(ts_multi, 1); -- { serverError BAD_ARGUMENTS }
SELECT * FROM timeSeriesSelector(ts_multi, [1, 2]); -- { serverError BAD_ARGUMENTS }
SELECT * FROM timeSeriesSelector(ts_multi, ['up', NULL]); -- { serverError BAD_ARGUMENTS }

-- A table of version 14: its tags table stores a row of a time series per time bucket with samples of it.
SELECT '-- a table with bucketed tags';
CREATE TABLE ts_multi_bucketed ENGINE = TimeSeries SETTINGS version = 14, recent_samples_ttl_seconds = 0;
INSERT INTO ts_multi_bucketed (metric_name, tags, samples) VALUES
    ('m', map('host', 'h1'), [(toDateTime64(100, 3), 1.), (toDateTime64(200000, 3), 2.)]),
    ('n', map('host', 'h2'), [(toDateTime64(100, 3), 3.)]);
SELECT tags FROM timeSeriesSelector(ts_multi_bucketed, ['m', 'n']) ORDER BY tags;
SELECT tags FROM timeSeriesSelector(ts_multi_bucketed, ['m', 'n'], min_time = 190000, max_time = 210000) ORDER BY tags;
SELECT count(), sum(value)
FROM timeSeriesSelector(ts_multi_bucketed, ['m', 'n', '{host="h1"}'], min_time = 0, max_time = 300000, return_columns = 'id_timestamp_value');

DROP TABLE ts_multi;
DROP TABLE ts_multi_bucketed;
